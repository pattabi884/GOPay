// Package kafkax holds the one consumer loop every GOPay service shares.
//
// The loop gives at-least-once processing with a dead-letter queue:
//
//	fetch ──► handle ──ok──► commit offset ──► fetch next
//	             │
//	           error
//	             │  retry with backoff (1s, 2s, 4s by default)
//	             ▼
//	       still failing, or the message can never succeed (bad JSON,
//	       invalid input) ──► write it to the DLQ topic ──► commit offset
//
// Why a DLQ? Without it, one "poison" message that always fails would be
// fetched again and again and the whole partition would stop behind it.
// Parking it on audit.dlq keeps the line moving, and nothing is lost: the
// audit service stores every dead letter for a human to look at.
package kafkax

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/segmentio/kafka-go"

	"gopay/pkg/apperrors"
	"gopay/pkg/faultpoint"
)

// DLQ reason codes.
const (
	ReasonInvalidPayload     = "INVALID_PAYLOAD"
	ReasonMaxRetriesExceeded = "MAX_RETRIES_EXCEEDED"
)

// DefaultDLQTopic is where every service parks messages it gave up on.
const DefaultDLQTopic = "audit.dlq"

// Reader is the part of *kafka.Reader the loop needs. Tests pass a fake.
type Reader interface {
	FetchMessage(ctx context.Context) (kafka.Message, error)
	CommitMessages(ctx context.Context, msgs ...kafka.Message) error
	Close() error
}

// Writer is the part of *kafka.Writer the DLQ needs.
type Writer interface {
	WriteMessages(ctx context.Context, msgs ...kafka.Message) error
}

// Handler processes one message. Return nil on success. Wrap an error with
// Permanent (or return one wrapping apperrors.ErrInvalidInput) when retrying
// cannot help; it then goes straight to the DLQ.
type Handler func(ctx context.Context, msg kafka.Message) error

type permanentError struct{ err error }

func (e permanentError) Error() string { return e.err.Error() }
func (e permanentError) Unwrap() error { return e.err }

// Permanent marks err as "will never succeed, do not retry".
func Permanent(err error) error {
	if err == nil {
		return nil
	}
	return permanentError{err: err}
}

// IsPermanent reports whether retrying err is pointless.
func IsPermanent(err error) bool {
	var p permanentError
	return errors.As(err, &p) || errors.Is(err, apperrors.ErrInvalidInput)
}

// DeadLetter is the JSON body written to the DLQ topic.
type DeadLetter struct {
	Consumer          string          `json:"consumer"`
	OriginalTopic     string          `json:"original_topic"`
	OriginalPartition int             `json:"original_partition"`
	OriginalOffset    int64           `json:"original_offset"`
	Reason            string          `json:"reason"`
	Error             string          `json:"error"`
	Attempts          int             `json:"attempts"`
	Payload           json.RawMessage `json:"payload,omitempty"`
	RawPayload        string          `json:"raw_payload,omitempty"`
	FailedAt          time.Time       `json:"failed_at"`
}

// Config wires a Consumer.
type Config struct {
	// Name identifies the consumer in logs, the DLQ and its fault point,
	// e.g. "payment.order_created".
	Name    string
	Reader  Reader
	Handler Handler
	DLQ     Writer
	// DLQTopic defaults to DefaultDLQTopic.
	DLQTopic string
	Logger   *slog.Logger
	// MaxRetries after the first attempt. Default 3.
	MaxRetries int
	// Backoff returns the wait before retry n (1-based). Default 1s, 2s, 4s...
	Backoff func(retry int) time.Duration
}

// Consumer runs the loop described in the package comment.
type Consumer struct {
	cfg        Config
	faultPoint string
}

// New builds a Consumer, filling in defaults.
func New(cfg Config) *Consumer {
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	if cfg.MaxRetries == 0 {
		cfg.MaxRetries = 3
	}
	if cfg.MaxRetries < 0 {
		cfg.MaxRetries = 0
	}
	if cfg.Backoff == nil {
		cfg.Backoff = func(retry int) time.Duration { return time.Second << (retry - 1) }
	}
	if cfg.DLQTopic == "" {
		cfg.DLQTopic = DefaultDLQTopic
	}
	return &Consumer{cfg: cfg, faultPoint: faultpoint.ConsumerAfterHandleBeforeCommit(cfg.Name)}
}

// Run blocks until ctx is cancelled.
func (c *Consumer) Run(ctx context.Context) {
	log := c.cfg.Logger.With(slog.String("consumer", c.cfg.Name))
	log.Info("consumer started")

	for {
		msg, err := c.cfg.Reader.FetchMessage(ctx)
		if err != nil {
			if ctx.Err() != nil {
				log.Info("consumer stopped")
				return
			}
			log.Error("fetch message", slog.String("error", err.Error()))
			if !sleep(ctx, time.Second) {
				return
			}
			continue
		}

		if !c.process(ctx, log, msg) {
			return // ctx cancelled mid-retry: leave the offset uncommitted
		}

		// The gap a crash loves: work is done, Kafka doesn't know yet.
		// After a restart Kafka redelivers this message, so every handler
		// must be idempotent. The chaos harness proves they are.
		faultpoint.Hit(c.faultPoint)

		if err := c.cfg.Reader.CommitMessages(ctx, msg); err != nil {
			// Not fatal: the message will be redelivered and the
			// idempotent handler will skip it.
			log.Error("commit offset", slog.String("error", err.Error()),
				slog.Int64("offset", msg.Offset), slog.Int("partition", msg.Partition))
			continue
		}
		log.Debug("offset committed", slog.Int64("offset", msg.Offset), slog.Int("partition", msg.Partition))
	}
}

// process handles msg with retries, then dead-letters it if needed.
// It returns false only if ctx was cancelled before the message was dealt with.
func (c *Consumer) process(ctx context.Context, log *slog.Logger, msg kafka.Message) bool {
	attempts := 0
	var lastErr error
	for {
		attempts++
		lastErr = c.cfg.Handler(ctx, msg)
		if lastErr == nil {
			return true
		}
		if ctx.Err() != nil {
			return false
		}
		if IsPermanent(lastErr) {
			log.Warn("message can never succeed, dead-lettering",
				slog.String("error", lastErr.Error()), slog.Int64("offset", msg.Offset))
			return c.deadLetter(ctx, log, msg, ReasonInvalidPayload, lastErr, attempts)
		}
		if attempts > c.cfg.MaxRetries {
			log.Error("retries exhausted, dead-lettering",
				slog.String("error", lastErr.Error()), slog.Int("attempts", attempts), slog.Int64("offset", msg.Offset))
			return c.deadLetter(ctx, log, msg, ReasonMaxRetriesExceeded, lastErr, attempts)
		}
		wait := c.cfg.Backoff(attempts)
		log.Warn("handler failed, will retry",
			slog.String("error", lastErr.Error()), slog.Int("attempt", attempts), slog.Duration("wait", wait))
		if !sleep(ctx, wait) {
			return false
		}
	}
}

// deadLetter writes msg to the DLQ. It keeps trying until the write succeeds
// or ctx ends, because committing the offset without a successful DLQ write
// would lose the message.
func (c *Consumer) deadLetter(ctx context.Context, log *slog.Logger, msg kafka.Message, reason string, cause error, attempts int) bool {
	letter := DeadLetter{
		Consumer:          c.cfg.Name,
		OriginalTopic:     msg.Topic,
		OriginalPartition: msg.Partition,
		OriginalOffset:    msg.Offset,
		Reason:            reason,
		Error:             cause.Error(),
		Attempts:          attempts,
		FailedAt:          time.Now().UTC(),
	}
	if json.Valid(msg.Value) {
		letter.Payload = json.RawMessage(msg.Value)
	} else {
		letter.RawPayload = string(msg.Value)
	}
	body, err := json.Marshal(letter)
	if err != nil {
		log.Error("marshal dead letter", slog.String("error", err.Error()))
		return false
	}
	out := kafka.Message{
		Topic:   c.cfg.DLQTopic,
		Key:     msg.Key,
		Value:   body,
		Headers: append(append([]kafka.Header{}, msg.Headers...), kafka.Header{Key: "dlq_reason", Value: []byte(reason)}),
		Time:    time.Now().UTC(),
	}
	for try := 1; ; try++ {
		if err := c.cfg.DLQ.WriteMessages(ctx, out); err == nil {
			log.Warn("message dead-lettered", slog.String("reason", reason), slog.String("dlq", c.cfg.DLQTopic))
			return true
		} else {
			log.Error("write dead letter", slog.String("error", err.Error()), slog.Int("try", try))
		}
		if !sleep(ctx, time.Second) {
			return false
		}
	}
}

// Close closes the reader.
func (c *Consumer) Close() error { return c.cfg.Reader.Close() }

func sleep(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}

// NewReader returns a kafka-go reader set up the way every GOPay consumer
// wants it: a consumer group, start from the oldest message the first time,
// and manual commits only (CommitInterval 0), never auto-commit.
func NewReader(brokers []string, topic, groupID string) *kafka.Reader {
	return kafka.NewReader(kafka.ReaderConfig{
		Brokers:        brokers,
		Topic:          topic,
		GroupID:        groupID,
		StartOffset:    kafka.FirstOffset,
		CommitInterval: 0,
		MinBytes:       1,
		MaxBytes:       10e6,
		MaxWait:        500 * time.Millisecond,
		// If a consumer dies without saying goodbye (a crash), the broker
		// waits SessionTimeout before handing its partitions to someone
		// else. 10s keeps recovery quick; kafka-go's default is 30s.
		SessionTimeout:    10 * time.Second,
		HeartbeatInterval: time.Second,
		RebalanceTimeout:  10 * time.Second,
	})
}

// NewWriter returns a synchronous writer that waits for all in-sync
// replicas to acknowledge (acks=all), so "written" really means durable.
func NewWriter(brokers []string) *kafka.Writer {
	return &kafka.Writer{
		Addr:                   kafka.TCP(brokers...),
		RequiredAcks:           kafka.RequireAll,
		Async:                  false,
		AllowAutoTopicCreation: true,
		BatchTimeout:           10 * time.Millisecond,
	}
}

// HeaderValue returns the value of a Kafka header, or "".
func HeaderValue(headers []kafka.Header, key string) string {
	for _, h := range headers {
		if h.Key == key {
			return string(h.Value)
		}
	}
	return ""
}

// DecodeJSON unmarshals msg.Value into v, marking bad JSON as permanent.
func DecodeJSON(msg kafka.Message, v any) error {
	if err := json.Unmarshal(msg.Value, v); err != nil {
		return Permanent(fmt.Errorf("decode %s payload: %w", msg.Topic, err))
	}
	return nil
}
