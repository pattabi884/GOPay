package consumer

import (
	"context"
	"log/slog"
	"time"

	"github.com/google/uuid"
	"github.com/segmentio/kafka-go"
	"github.com/shopspring/decimal"

	"gopay/payment-service/internal/usecase"
	"gopay/pkg/kafkax"
)

// OrderCreatedPayload is payment-service's own copy of the event shape.
// Services share event CONTRACTS (JSON field names), not Go types, so each
// can be deployed on its own.
type OrderCreatedPayload struct {
	OrderID    uuid.UUID       `json:"order_id"`
	CustomerID uuid.UUID       `json:"customer_id"`
	ProductID  uuid.UUID       `json:"product_id"`
	Amount     decimal.Decimal `json:"amount"`
	Currency   string          `json:"currency"`
	Status     string          `json:"status"`
	CreatedAt  time.Time       `json:"created_at"`
}

// OrderCreatedHandler starts a payment for every new order.
type OrderCreatedHandler struct {
	logger               *slog.Logger
	createPaymentUsecase *usecase.CreatePaymentFromOrderUsecase
}

func NewOrderCreatedHandler(createPaymentUsecase *usecase.CreatePaymentFromOrderUsecase, logger *slog.Logger) *OrderCreatedHandler {
	return &OrderCreatedHandler{logger: logger, createPaymentUsecase: createPaymentUsecase}
}

func (h *OrderCreatedHandler) Handle(ctx context.Context, msg kafka.Message) error {
	var payload OrderCreatedPayload
	if err := kafkax.DecodeJSON(msg, &payload); err != nil {
		return err
	}

	result, err := h.createPaymentUsecase.Execute(ctx, usecase.CreatePaymentFromOrderInput{
		OrderID:    payload.OrderID,
		CustomerID: payload.CustomerID,
		Amount:     payload.Amount,
		Currency:   payload.Currency,
	})
	if err != nil {
		return err // ErrInvalidInput is permanent (straight to DLQ); the rest is retried
	}

	h.logger.Info("order.created processed",
		slog.String("event_type", kafkax.HeaderValue(msg.Headers, "event_type")),
		slog.String("event_id", kafkax.HeaderValue(msg.Headers, "event_id")),
		slog.String("order_id", payload.OrderID.String()),
		slog.String("amount", payload.Amount.String()),
		slog.String("currency", payload.Currency),
		slog.Bool("payment_created", result.Created), // false = redelivery, a no-op
		slog.Int("risk_score", result.Risk.Score),
		slog.Bool("risk_flagged", result.Risk.Flagged),
		slog.Int("partition", msg.Partition),
		slog.Int64("offset", msg.Offset),
	)
	return nil
}
