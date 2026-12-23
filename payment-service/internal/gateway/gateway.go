package gateway

import (
	"context"

	"github.com/shopspring/decimal"
)

// Gateway is the "port" for a payment provider. The usecase only knows this
// interface, so tests plug in a fake and production plugs in Razorpay.

type CreateOrderResult struct {
	ProviderOrderID string
	Status          string
}

type Gateway interface {
	CreateOrder(ctx context.Context, amount decimal.Decimal, currency, receipt string) (CreateOrderResult, error)
}
