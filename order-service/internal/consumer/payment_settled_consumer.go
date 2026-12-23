package consumer

import (
	"context"
	"errors"
	"log/slog"

	"github.com/segmentio/kafka-go"

	"gopay/order-service/internal/entity"
	"gopay/order-service/internal/usecase"
	"gopay/pkg/apperrors"
	"gopay/pkg/kafkax"
)

// PaymentSettledHandler turns a payment.settled message into a confirmed
// order. The fetch / retry / dead-letter / commit loop around it lives in
// pkg/kafkax, shared by every consumer in the repo.
type PaymentSettledHandler struct {
	logger              *slog.Logger
	confirmOrderUsecase *usecase.ConfirmOrderFromPaymentUsecase
}

func NewPaymentSettledHandler(confirmOrderUsecase *usecase.ConfirmOrderFromPaymentUsecase, logger *slog.Logger) *PaymentSettledHandler {
	return &PaymentSettledHandler{logger: logger, confirmOrderUsecase: confirmOrderUsecase}
}

func (h *PaymentSettledHandler) Handle(ctx context.Context, msg kafka.Message) error {
	var payload entity.PaymentSettledPayload
	if err := kafkax.DecodeJSON(msg, &payload); err != nil {
		return err
	}

	result, err := h.confirmOrderUsecase.Execute(ctx, usecase.ConfirmOrderFromPaymentInput{
		OrderID:   payload.OrderID,
		PaymentID: payload.PaymentID,
	})
	if err != nil {
		return permanentIfBusinessError(err)
	}

	h.logger.Info("payment.settled processed",
		slog.String("event_type", kafkax.HeaderValue(msg.Headers, "event_type")),
		slog.String("event_id", kafkax.HeaderValue(msg.Headers, "event_id")),
		slog.String("order_id", payload.OrderID.String()),
		slog.String("payment_id", payload.PaymentID.String()),
		slog.Bool("order_updated", result.Updated), // false = duplicate delivery, a no-op
		slog.Int("partition", msg.Partition),
		slog.Int64("offset", msg.Offset),
	)
	return nil
}

// permanentIfBusinessError: "order not found" or "order already cancelled"
// will not change on retry, so send those straight to the DLQ. Anything else
// (database down, timeout) is worth retrying.
func permanentIfBusinessError(err error) error {
	if errors.Is(err, apperrors.ErrNotFound) || errors.Is(err, apperrors.ErrConflict) {
		return kafkax.Permanent(err)
	}
	return err
}
