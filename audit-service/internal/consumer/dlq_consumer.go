package consumer

import (
	"context"
	"encoding/json"
	"log/slog"

	"github.com/segmentio/kafka-go"

	"gopay/audit-service/internal/entity"
	"gopay/pkg/kafkax"
)

type DeadLetterRepository interface {
	AppendDeadLetter(ctx context.Context, dl entity.DeadLetter) (bool, error)
}

// DeadLetterHandler stores every message on audit.dlq.
type DeadLetterHandler struct {
	logger *slog.Logger
	repo   DeadLetterRepository
}

func NewDeadLetterHandler(repo DeadLetterRepository, logger *slog.Logger) *DeadLetterHandler {
	return &DeadLetterHandler{logger: logger, repo: repo}
}

func (h *DeadLetterHandler) Handle(ctx context.Context, msg kafka.Message) error {
	var letter kafkax.DeadLetter
	body := msg.Value
	if err := json.Unmarshal(msg.Value, &letter); err != nil {
		// Even a broken dead letter is kept: wrap the raw bytes.
		letter.Reason = "UNREADABLE_DEAD_LETTER"
		letter.Error = err.Error()
		body, _ = json.Marshal(map[string]string{"raw": string(msg.Value)})
	}

	stored, err := h.repo.AppendDeadLetter(ctx, entity.DeadLetter{
		DLQPartition:      msg.Partition,
		DLQOffset:         msg.Offset,
		Consumer:          letter.Consumer,
		OriginalTopic:     letter.OriginalTopic,
		OriginalPartition: letter.OriginalPartition,
		OriginalOffset:    letter.OriginalOffset,
		Reason:            letter.Reason,
		Error:             letter.Error,
		Body:              body,
	})
	if err != nil {
		return err
	}
	h.logger.Warn("dead letter recorded",
		slog.String("from_consumer", letter.Consumer),
		slog.String("original_topic", letter.OriginalTopic),
		slog.Int64("original_offset", letter.OriginalOffset),
		slog.String("reason", letter.Reason),
		slog.Bool("stored", stored),
	)
	return nil
}
