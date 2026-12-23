package usecase

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/shopspring/decimal"

	"gopay/payment-service/internal/entity"
	"gopay/payment-service/internal/gateway"
	"gopay/payment-service/internal/risk"
	"gopay/pkg/apperrors"
	"gopay/pkg/faultpoint"
)

type PaymentRepository interface {
	CreateProcessingIfNotExists(ctx context.Context, payment entity.Payment) (bool, error)
	ExistsForOrder(ctx context.Context, orderID uuid.UUID) (bool, error)
	RiskProfile(ctx context.Context, customerID uuid.UUID, now time.Time) (risk.Profile, error)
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
	Risk    risk.Assessment
}

type CreatePaymentFromOrderUsecase struct {
	paymentRepo PaymentRepository
	gateway     gateway.Gateway
	now         func() time.Time // a clock we can replace in tests
}

func NewCreatePaymentFromOrderUsecase(paymentRepo PaymentRepository, gw gateway.Gateway) *CreatePaymentFromOrderUsecase {
	return &CreatePaymentFromOrderUsecase{
		paymentRepo: paymentRepo,
		gateway:     gw,
		now:         func() time.Time { return time.Now().UTC() },
	}
}

func (u *CreatePaymentFromOrderUsecase) Execute(
	ctx context.Context,
	input CreatePaymentFromOrderInput,
) (CreatePaymentFromOrderResult, error) {
	if input.OrderID == uuid.Nil || input.CustomerID == uuid.Nil {
		return CreatePaymentFromOrderResult{}, fmt.Errorf("validate ids: %w", apperrors.ErrInvalidInput)
	}
	if !input.Amount.GreaterThan(decimal.Zero) {
		return CreatePaymentFromOrderResult{}, fmt.Errorf("validate amount: %w", apperrors.ErrInvalidInput)
	}

	currency := strings.ToUpper(strings.TrimSpace(input.Currency))
	if len(currency) != 3 {
		return CreatePaymentFromOrderResult{}, fmt.Errorf("validate currency: %w", apperrors.ErrInvalidInput)
	}
	// Kafka delivers at least once, so seeing the same order.created twice is
	// normal. Without this check every redelivery would create (and throw
	// away) another Razorpay order. The chaos harness caught exactly that.
	// The check is an optimisation, not the guarantee: two deliveries racing
	// past it at the same moment are still settled by ON CONFLICT (order_id).
	exists, err := u.paymentRepo.ExistsForOrder(ctx, input.OrderID)
	if err != nil {
		return CreatePaymentFromOrderResult{}, fmt.Errorf("check existing payment: %w", err)
	}
	if exists {
		return CreatePaymentFromOrderResult{OrderID: input.OrderID, Created: false}, nil
	}

	payment := entity.NewPaymentFromOrder(input.OrderID, input.CustomerID, input.Amount, currency)

	// Risk flags: score the payment against the customer's history. A flag
	// is recorded on the payment; it never stops it.
	profile, err := u.paymentRepo.RiskProfile(ctx, input.CustomerID, u.now())
	if err != nil {
		return CreatePaymentFromOrderResult{}, fmt.Errorf("risk profile: %w", err)
	}
	payment.Risk = risk.Assess(profile, payment.Amount, u.now())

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

	// Crash here: Razorpay has an order, we have no row. Kafka redelivers
	// order.created, we create a SECOND Razorpay order and store that one.
	// The first is an orphan nobody can pay (its id was never handed out).
	faultpoint.Hit(faultpoint.PaymentAfterGatewayBeforeInsert)

	created, err := u.paymentRepo.CreateProcessingIfNotExists(ctx, payment)
	if err != nil {
		return CreatePaymentFromOrderResult{}, fmt.Errorf("create payment from order: %w", err)
	}

	return CreatePaymentFromOrderResult{OrderID: input.OrderID, Created: created, Risk: payment.Risk}, nil

}
