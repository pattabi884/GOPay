package entity

import (
	"time"

	"github.com/google/uuid"
	"github.com/shopspring/decimal"

	"gopay/payment-service/internal/risk"
)

type PaymentStatus string

const (
	PaymentStatusProcessing PaymentStatus = "processing"
	PaymentStatusCompleted  PaymentStatus = "completed"
	PaymentStatusFailed     PaymentStatus = "failed"
)

type Payment struct {
	ID              uuid.UUID
	OrderID         uuid.UUID
	CustomerID      uuid.UUID
	Amount          decimal.Decimal
	Currency        string
	Status          PaymentStatus
	Version         int
	RazorpayOrderID string
	// Risk is filled by the rule-based scorer when the payment is created.
	Risk      risk.Assessment
	CreatedAt time.Time
	UpdatedAt time.Time
}

func NewPaymentFromOrder(orderID, customerID uuid.UUID, amount decimal.Decimal, currency string) Payment {
	now := time.Now().UTC()

	return Payment{
		ID:         uuid.New(),
		OrderID:    orderID,
		CustomerID: customerID,
		Amount:     amount,
		Currency:   currency,
		Status:     PaymentStatusProcessing,
		Version:    1,
		Risk:       risk.Assessment{Reasons: []risk.Reason{}},
		CreatedAt:  now,
		UpdatedAt:  now,
	}
}

func (p *Payment) MarkCompleted() {
	p.Status = PaymentStatusCompleted
	p.Version++
	p.UpdatedAt = time.Now().UTC()
}

func (p *Payment) MarkFailed() {
	p.Status = PaymentStatusFailed
	p.Version++
	p.UpdatedAt = time.Now().UTC()
}
