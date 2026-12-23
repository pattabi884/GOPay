package consumer

import (
	"context"
	"log/slog"

	"github.com/segmentio/kafka-go"

	"gopay/order-service/internal/entity"
	"gopay/order-service/internal/usecase"
	"gopay/pkg/kafkax"
)

// PaymentFailedHandler turns a payment.failed message into a cancelled order.
type PaymentFailedHandler struct {
	logger             *slog.Logger
	cancelOrderUsecase *usecase.CancelOrderFromPaymentUsecase
}

func NewPaymentFailedHandler(cancelOrderUsecase *usecase.CancelOrderFromPaymentUsecase, logger *slog.Logger) *PaymentFailedHandler {
	return &PaymentFailedHandler{logger: logger, cancelOrderUsecase: cancelOrderUsecase}
}

func (h *PaymentFailedHandler) Handle(ctx context.Context, msg kafka.Message) error {
	var payload entity.PaymentFailedPayload
	if err := kafkax.DecodeJSON(msg, &payload); err != nil {
		return err
	}

	result, err := h.cancelOrderUsecase.Execute(ctx, usecase.CancelOrderFromPaymentInput{
		OrderID:   payload.OrderID,
		PaymentID: payload.PaymentID,
		Reason:    payload.Reason,
	})
	if err != nil {
		return permanentIfBusinessError(err)
	}

	h.logger.Info("payment.failed processed",
		slog.String("event_type", kafkax.HeaderValue(msg.Headers, "event_type")),
		slog.String("event_id", kafkax.HeaderValue(msg.Headers, "event_id")),
		slog.String("order_id", payload.OrderID.String()),
		slog.String("payment_id", payload.PaymentID.String()),
		slog.String("reason", payload.Reason),
		slog.Bool("order_updated", result.Updated),
		slog.Int("partition", msg.Partition),
		slog.Int64("offset", msg.Offset),
	)
	return nil
}
