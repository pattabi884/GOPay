package usecase

import (
	"context"
	"fmt"
	"strings"

	"github.com/google/uuid"
	"github.com/shopspring/decimal"

	"gopay/payment-service/internal/entity"
	"gopay/payment-service/internal/gateway"
	"gopay/pkg/apperrors"
)

type PaymentRepository interface {
	CreateProcessingIfNotExists(ctx context.Context, payment entity.Payment) (bool, error)
	//CreateFailedIfNotExists(ctx context.Context, payment entity.Payment, reason string) (bool, error)
}

type CreatePaymentFromOrderInput struct {
	OrderID    uuid.UUID
	CustomerID uuid.UUID
	Amount     decimal.Decimal
	Currency   string
}

type CreatePaymentFromOrderResult struct {
	OrderID uuid.UUID
	Created bool
}

type CreatePaymentFromOrderUsecase struct {
	paymentRepo PaymentRepository
	gateway     gateway.Gateway
}

func NewCreatePaymentFromOrderUsecase(paymentRepo PaymentRepository, gw gateway.Gateway) *CreatePaymentFromOrderUsecase {
	return &CreatePaymentFromOrderUsecase{
		paymentRepo: paymentRepo,
		gateway:     gw,
	}
}

func (u *CreatePaymentFromOrderUsecase) Execute(
	ctx context.Context,
	input CreatePaymentFromOrderInput,
) (CreatePaymentFromOrderResult, error) {
	if !input.Amount.GreaterThan(decimal.Zero) {
		return CreatePaymentFromOrderResult{}, fmt.Errorf("validate amount: %w", apperrors.ErrInvalidInput)
	}

	currency := strings.ToUpper(strings.TrimSpace(input.Currency))
	if len(currency) != 3 {
		return CreatePaymentFromOrderResult{}, fmt.Errorf("validate currency: %w", apperrors.ErrInvalidInput)
	}
	payment := entity.NewPaymentFromOrder(input.OrderID, input.CustomerID, input.Amount, currency)

	// ORDERING DECISION (interview answer, in code):
	// Razorpay FIRST, insert SECOND. A crash between them leaves an orphan
	// Razorpay order — inert, unpayable (its id is never handed out), free.
	// The reverse order leaves a 'processing' row with no gateway id that
	// redelivery can never repair (OnConflict skips it) — stuck forever.
	// A DB transaction CANNOT fix this: Postgres can't roll back an HTTP
	// call. Atomicity ends at the database boundary — same law that makes
	// the outbox relay exist.
	res, err := u.gateway.CreateOrder(ctx, payment.Amount, payment.Currency, payment.OrderID.String())
	if err != nil {
		return CreatePaymentFromOrderResult{}, fmt.Errorf("create gateway order: %w", err)
	}

	payment.RazorpayOrderID = res.ProviderOrderID

	created, err := u.paymentRepo.CreateProcessingIfNotExists(ctx, payment)
	if err != nil {
		return CreatePaymentFromOrderResult{}, fmt.Errorf("create payment from order: %w", err)
	}

	return CreatePaymentFromOrderResult{OrderID: input.OrderID, Created: created}, nil

}
