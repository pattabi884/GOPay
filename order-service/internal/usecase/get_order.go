package usecase

import (
	"context"
	"fmt"

	"github.com/google/uuid"

	"gopay/order-service/internal/entity"
	"gopay/pkg/apperrors"
)

// GetOrderRepository is the one method this usecase needs. Defining the
// interface here, next to its only user, is a Go habit: "accept interfaces,
// return structs". The real repository satisfies it without knowing it exists.
type GetOrderRepository interface {
	FindByID(ctx context.Context, orderID uuid.UUID) (entity.Order, error)
}

type GetOrderUsecase struct {
	orderRepo GetOrderRepository
}

func NewGetOrderUsecase(orderRepo GetOrderRepository) *GetOrderUsecase {
	return &GetOrderUsecase{orderRepo: orderRepo}
}

func (u *GetOrderUsecase) Execute(ctx context.Context, rawID string) (entity.Order, error) {
	id, err := uuid.Parse(rawID)
	if err != nil {
		return entity.Order{}, fmt.Errorf("parse order id: %w", apperrors.ErrInvalidInput)
	}
	order, err := u.orderRepo.FindByID(ctx, id)
	if err != nil {
		return entity.Order{}, fmt.Errorf("get order: %w", err)
	}
	return order, nil
}
