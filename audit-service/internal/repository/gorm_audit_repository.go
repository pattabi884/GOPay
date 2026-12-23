package repository

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/google/uuid"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"

	"gopay/audit-service/internal/entity"
	"gopay/pkg/apperrors"
)

type GormAuditRepository struct {
	db *gorm.DB
}

func NewGormAuditRepository(db *gorm.DB) *GormAuditRepository {
	return &GormAuditRepository{db: db}
}

type auditEventModel struct {
	ID          int64           `gorm:"primaryKey"`
	EventID     int64           `gorm:"not null"`
	EventType   string          `gorm:"type:varchar(100);not null"`
	AggregateID uuid.UUID       `gorm:"type:uuid;not null"`
	Topic       string          `gorm:"type:varchar(100);not null"`
	Payload     json.RawMessage `gorm:"type:jsonb;not null"`
	RecordedAt  time.Time       `gorm:"not null"`
}

func (auditEventModel) TableName() string {
	return "audit_events"
}

func (r *GormAuditRepository) Append(ctx context.Context, event entity.AuditEvent) (bool, error) {
	model := auditEventModel{
		EventID:     event.EventID,
		EventType:   event.EventType,
		AggregateID: event.AggregateID,
		Topic:       event.Topic,
		Payload:     event.Payload,
		RecordedAt:  event.RecordedAt,
	}

	result := r.db.WithContext(ctx).
		Clauses(clause.OnConflict{
			Columns:   []clause.Column{{Name: "event_type"}, {Name: "event_id"}},
			DoNothing: true,
		}).
		Create(&model)

	if result.Error != nil {
		return false, fmt.Errorf("insert audit event: %v: %w", result.Error, apperrors.ErrInternal)
	}

	return result.RowsAffected == 1, nil
}

// List returns audit events oldest first, using keyset pagination: pass the
// last id you saw as afterID to get the next page. Unlike OFFSET, the cost of
// a page does not grow with how deep you are.
func (r *GormAuditRepository) List(ctx context.Context, aggregateID *uuid.UUID, afterID int64, limit int) ([]entity.AuditEvent, error) {
	q := r.db.WithContext(ctx).Model(&auditEventModel{}).Where("id > ?", afterID)
	if aggregateID != nil {
		q = q.Where("aggregate_id = ?", *aggregateID)
	}
	var rows []auditEventModel
	if err := q.Order("id ASC").Limit(limit).Find(&rows).Error; err != nil {
		return nil, fmt.Errorf("list audit events: %v: %w", err, apperrors.ErrInternal)
	}
	out := make([]entity.AuditEvent, 0, len(rows))
	for _, m := range rows {
		out = append(out, entity.AuditEvent{
			ID: m.ID, EventID: m.EventID, EventType: m.EventType, AggregateID: m.AggregateID,
			Topic: m.Topic, Payload: m.Payload, RecordedAt: m.RecordedAt,
		})
	}
	return out, nil
}

type deadLetterModel struct {
	ID                int64 `gorm:"primaryKey"`
	DLQPartition      int   `gorm:"column:dlq_partition"`
	DLQOffset         int64 `gorm:"column:dlq_offset"`
	Consumer          string
	OriginalTopic     string
	OriginalPartition int
	OriginalOffset    int64
	Reason            string
	Error             string
	Body              json.RawMessage `gorm:"type:jsonb"`
	RecordedAt        time.Time
}

func (deadLetterModel) TableName() string { return "dead_letters" }

// AppendDeadLetter stores a dead letter once per DLQ position.
func (r *GormAuditRepository) AppendDeadLetter(ctx context.Context, dl entity.DeadLetter) (bool, error) {
	model := deadLetterModel{
		DLQPartition: dl.DLQPartition, DLQOffset: dl.DLQOffset, Consumer: dl.Consumer,
		OriginalTopic: dl.OriginalTopic, OriginalPartition: dl.OriginalPartition, OriginalOffset: dl.OriginalOffset,
		Reason: dl.Reason, Error: dl.Error, Body: dl.Body, RecordedAt: time.Now().UTC(),
	}
	res := r.db.WithContext(ctx).Clauses(clause.OnConflict{
		Columns:   []clause.Column{{Name: "dlq_partition"}, {Name: "dlq_offset"}},
		DoNothing: true,
	}).Create(&model)
	if res.Error != nil {
		return false, fmt.Errorf("insert dead letter: %v: %w", res.Error, apperrors.ErrInternal)
	}
	return res.RowsAffected == 1, nil
}

// ListDeadLetters returns dead letters, newest first.
func (r *GormAuditRepository) ListDeadLetters(ctx context.Context, limit int) ([]entity.DeadLetter, error) {
	var rows []deadLetterModel
	if err := r.db.WithContext(ctx).Order("id DESC").Limit(limit).Find(&rows).Error; err != nil {
		return nil, fmt.Errorf("list dead letters: %v: %w", err, apperrors.ErrInternal)
	}
	out := make([]entity.DeadLetter, 0, len(rows))
	for _, m := range rows {
		out = append(out, entity.DeadLetter{
			ID: m.ID, DLQPartition: m.DLQPartition, DLQOffset: m.DLQOffset, Consumer: m.Consumer,
			OriginalTopic: m.OriginalTopic, OriginalPartition: m.OriginalPartition, OriginalOffset: m.OriginalOffset,
			Reason: m.Reason, Error: m.Error, Body: m.Body, RecordedAt: m.RecordedAt,
		})
	}
	return out, nil
}
