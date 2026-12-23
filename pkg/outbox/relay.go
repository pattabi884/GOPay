// Package outbox implements the transactional outbox relay.
//
// The problem: a service must change its database AND tell Kafka about it.
// Two systems cannot be updated atomically, so a crash between the two writes
// either loses the event or announces something that never happened.
//
// The fix: write the event into an outbox_events table in the SAME database
// transaction as the business change. Either both commit or neither does.
// Then this relay, running in the background, copies committed outbox rows
// to Kafka and marks them published.
//
// Fast path: a cursor in Redis remembers the last id published, so each poll
// is an index seek (id > cursor) instead of a scan.
// Safety net: ids are handed out when a row is INSERTed, but transactions can
// COMMIT in a different order. A row with a smaller id can appear after the
// cursor has already moved past it. Every SweepEvery polls, publishSweep looks
// for unpublished rows older than SweepGrace, ignoring the cursor, and
// publishes those laggards. The cursor is an optimisation; the published flag
// is the truth.
package outbox

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
	"gorm.io/gorm"

	"gopay/pkg/faultpoint"
)

type Event struct {
	ID          int64
	AggregateID uuid.UUID
	EventType   string
	Payload     json.RawMessage
	CreatedAt   time.Time
}

type Publisher interface {
	Publish(ctx context.Context, event Event) error
}

type RelayConfig struct {
	ServiceName  string
	DB           *gorm.DB
	Redis        *redis.Client
	Publisher    Publisher
	Logger       *slog.Logger
	PollInterval time.Duration
	BatchSize    int
	SweepEvery   int
	SweepGrace   time.Duration
}

type Relay struct {
	serviceName  string
	db           *gorm.DB
	redis        *redis.Client
	publisher    Publisher
	logger       *slog.Logger
	pollInterval time.Duration
	batchSize    int
	sweepEvery   int
	sweepGrace   time.Duration
}

type outboxEventModel struct {
	ID          int64           `gorm:"primaryKey"`
	AggregateID uuid.UUID       `gorm:"type:uuid;not null"`
	EventType   string          `gorm:"type:varchar(100);not null"`
	Payload     json.RawMessage `gorm:"type:jsonb;not null"`
	Published   bool            `gorm:"not null"`
	CreatedAt   time.Time       `gorm:"not null"`
}

func (outboxEventModel) TableName() string {
	return "outbox_events"
}

func NewRelay(cfg RelayConfig) *Relay {
	if cfg.PollInterval == 0 {
		cfg.PollInterval = 500 * time.Millisecond
	}
	if cfg.BatchSize == 0 {
		cfg.BatchSize = 100
	}
	if cfg.SweepEvery == 0 {
		cfg.SweepEvery = 60
	}
	if cfg.SweepGrace == 0 {
		cfg.SweepGrace = 10 * time.Second
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	return &Relay{
		serviceName:  cfg.ServiceName,
		db:           cfg.DB,
		redis:        cfg.Redis,
		publisher:    cfg.Publisher,
		logger:       cfg.Logger,
		pollInterval: cfg.PollInterval,
		batchSize:    cfg.BatchSize,
		sweepEvery:   cfg.SweepEvery,
		sweepGrace:   cfg.SweepGrace,
	}
}

func (r *Relay) Run(ctx context.Context) {
	ticker := time.NewTicker(r.pollInterval)
	defer ticker.Stop()

	r.logger.Info("outbox relay started", slog.String("service", r.serviceName))

	polls := 0
	for {
		if err := r.publishBatch(ctx); err != nil {
			r.logger.Error("outbox relay batch failed", slog.String("error", err.Error()))
		}

		polls++
		if polls >= r.sweepEvery {
			polls = 0
			if err := r.publishSweep(ctx); err != nil {
				r.logger.Error("outbox relay sweep failed", slog.String("error", err.Error()))
			}
		}

		select {
		case <-ctx.Done():
			r.logger.Info("outbox relay stopped", slog.String("service", r.serviceName))
			return
		case <-ticker.C:
		}
	}
}

func (r *Relay) publishSweep(ctx context.Context) error {
	cutoff := time.Now().UTC().Add(-r.sweepGrace)

	var rows []outboxEventModel
	if err := r.db.WithContext(ctx).
		Where("published = ? AND created_at < ?", false, cutoff).
		Order("id ASC").
		Limit(r.batchSize).
		Find(&rows).Error; err != nil {
		return fmt.Errorf("query outbox laggards: %w", err)
	}

	if len(rows) == 0 {
		return nil
	}

	for _, row := range rows {
		event := Event{
			ID:          row.ID,
			AggregateID: row.AggregateID,
			EventType:   row.EventType,
			Payload:     row.Payload,
			CreatedAt:   row.CreatedAt,
		}

		if err := r.publisher.Publish(ctx, event); err != nil {
			return fmt.Errorf("publish laggard event %d: %w", row.ID, err)
		}
		faultpoint.Hit(faultpoint.RelayAfterPublishBeforeMark)
		if err := r.markPublished(ctx, row.ID); err != nil {
			return fmt.Errorf("mark laggard event %d published: %w", row.ID, err)
		}
	}

	r.logger.Warn("outbox relay swept laggard events",
		slog.String("service", r.serviceName),
		slog.Int("count", len(rows)),
	)

	return nil
}

func (r *Relay) publishBatch(ctx context.Context) error {
	cursor, err := r.loadCursor(ctx)
	if err != nil {
		return fmt.Errorf("load cursor: %w", err)
	}

	var rows []outboxEventModel
	if err := r.db.WithContext(ctx).
		Where("id > ? AND published = ?", cursor, false).
		Order("id ASC").
		Limit(r.batchSize).
		Find(&rows).Error; err != nil {
		return fmt.Errorf("query outbox events: %w", err)
	}

	for _, row := range rows {
		event := Event{
			ID:          row.ID,
			AggregateID: row.AggregateID,
			EventType:   row.EventType,
			Payload:     row.Payload,
			CreatedAt:   row.CreatedAt,
		}

		if err := r.publisher.Publish(ctx, event); err != nil {
			return fmt.Errorf("publish event %d: %w", row.ID, err)
		}
		// Crash here: Kafka has the event, the row still says unpublished.
		// After restart it is published AGAIN. Consumers dedupe, so that's safe.
		faultpoint.Hit(faultpoint.RelayAfterPublishBeforeMark)
		if err := r.markPublished(ctx, row.ID); err != nil {
			return fmt.Errorf("mark event %d published: %w", row.ID, err)
		}
		// Crash here: the row says published, the cursor lags behind. The
		// next query skips published rows, so the lag is harmless.
		faultpoint.Hit(faultpoint.RelayAfterMarkBeforeCursor)
		if err := r.saveCursor(ctx, row.ID); err != nil {
			return fmt.Errorf("save cursor %d: %w", row.ID, err)
		}
	}

	return nil
}

func (r *Relay) cursorKey() string {
	return fmt.Sprintf("outbox:cursor:%s", r.serviceName)
}

func (r *Relay) loadCursor(ctx context.Context) (int64, error) {
	value, err := r.redis.Get(ctx, r.cursorKey()).Result()
	if errors.Is(err, redis.Nil) {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	return strconv.ParseInt(value, 10, 64)
}

func (r *Relay) saveCursor(ctx context.Context, id int64) error {
	return r.redis.Set(ctx, r.cursorKey(), strconv.FormatInt(id, 10), 0).Err()
}

func (r *Relay) markPublished(ctx context.Context, id int64) error {
	return r.db.WithContext(ctx).
		Model(&outboxEventModel{}).
		Where("id = ? AND published = ?", id, false).
		Update("published", true).Error
}
