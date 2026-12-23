package usecase

import (
	"context"
	"fmt"

	"github.com/google/uuid"

	"gopay/payment-service/internal/entity"
	"gopay/pkg/apperrors"
)

type GetPaymentRepository interface {
	FindByOrderID(ctx context.Context, orderID uuid.UUID) (entity.Payment, error)
}

// GetPaymentByOrderUsecase answers "what happened to the payment for this
// order?". The client needs razorpay_order_id from it to open Razorpay's
// checkout.
type GetPaymentByOrderUsecase struct {
	repo GetPaymentRepository
}

func NewGetPaymentByOrderUsecase(repo GetPaymentRepository) *GetPaymentByOrderUsecase {
	return &GetPaymentByOrderUsecase{repo: repo}
}

func (u *GetPaymentByOrderUsecase) Execute(ctx context.Context, rawOrderID string) (entity.Payment, error) {
	orderID, err := uuid.Parse(rawOrderID)
	if err != nil {
		return entity.Payment{}, fmt.Errorf("parse order id: %w", apperrors.ErrInvalidInput)
	}
	p, err := u.repo.FindByOrderID(ctx, orderID)
	if err != nil {
		return entity.Payment{}, fmt.Errorf("get payment: %w", err)
	}
	return p, nil
}
