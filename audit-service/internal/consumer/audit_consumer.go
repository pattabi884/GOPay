package consumer

import (
	"context"
	"fmt"
	"log/slog"
	"strconv"

	"github.com/google/uuid"
	"github.com/segmentio/kafka-go"

	"gopay/audit-service/internal/usecase"
	"gopay/pkg/kafkax"
)

// AuditHandler records any event, from any topic, as an immutable audit row.
type AuditHandler struct {
	logger             *slog.Logger
	recordEventUsecase *usecase.RecordEventUsecase
}

func NewAuditHandler(recordEventUsecase *usecase.RecordEventUsecase, logger *slog.Logger) *AuditHandler {
	return &AuditHandler{logger: logger, recordEventUsecase: recordEventUsecase}
}

func (h *AuditHandler) Handle(ctx context.Context, msg kafka.Message) error {
	eventType := kafkax.HeaderValue(msg.Headers, "event_type")

	eventID, err := strconv.ParseInt(kafkax.HeaderValue(msg.Headers, "event_id"), 10, 64)
	if err != nil {
		return kafkax.Permanent(fmt.Errorf("parse event_id header: %w", err))
	}
	aggregateID, err := uuid.Parse(string(msg.Key))
	if err != nil {
		return kafkax.Permanent(fmt.Errorf("parse aggregate_id key: %w", err))
	}

	result, err := h.recordEventUsecase.Execute(ctx, usecase.RecordEventInput{
		EventID:     eventID,
		EventType:   eventType,
		Topic:       msg.Topic,
		AggregateID: aggregateID,
		Payload:     msg.Value,
	})
	if err != nil {
		return err
	}

	h.logger.Info("audit event processed",
		slog.String("event_type", eventType),
		slog.Int64("event_id", eventID),
		slog.String("aggregate_id", aggregateID.String()),
		slog.String("topic", msg.Topic),
		slog.Bool("recorded", result.Recorded), // false = duplicate delivery, ignored
		slog.Int("partition", msg.Partition),
		slog.Int64("offset", msg.Offset),
	)
	return nil
}
