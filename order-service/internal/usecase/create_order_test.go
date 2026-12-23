package usecase

import (
	"context"
	"errors"
	"testing"

	"github.com/shopspring/decimal"

	"gopay/order-service/internal/entity"
	"gopay/pkg/apperrors"
)

type memoryRepo struct{ orders []entity.Order }

func (m *memoryRepo) Create(_ context.Context, o entity.Order) error {
	m.orders = append(m.orders, o)
	return nil
}

func valid() CreateOrderInput {
	return CreateOrderInput{
		CustomerID: "11111111-1111-1111-1111-111111111111",
		ProductID:  "22222222-2222-2222-2222-222222222222",
		Amount:     decimal.RequireFromString("500.00"),
		Currency:   " inr ",
	}
}

func TestCreateOrderStartsPending(t *testing.T) {
	repo := &memoryRepo{}
	o, err := NewCreateOrderUsecase(repo).Execute(context.Background(), valid())
	if err != nil {
		t.Fatal(err)
	}
	if o.Status != entity.OrderStatusPending || o.Version != 1 || o.Currency != "INR" || len(repo.orders) != 1 {
		t.Fatalf("order = %+v", o)
	}
}

func TestCreateOrderRejectsBadInput(t *testing.T) {
	cases := map[string]func(*CreateOrderInput){
		"customer not a uuid": func(in *CreateOrderInput) { in.CustomerID = "bob" },
		"product not a uuid":  func(in *CreateOrderInput) { in.ProductID = "" },
		"zero amount":         func(in *CreateOrderInput) { in.Amount = decimal.Zero },
		"negative amount":     func(in *CreateOrderInput) { in.Amount = decimal.NewFromInt(-5) },
		"fractions of paise":  func(in *CreateOrderInput) { in.Amount = decimal.RequireFromString("1.005") },
		"currency too long":   func(in *CreateOrderInput) { in.Currency = "RUPEE" },
	}
	for name, mutate := range cases {
		t.Run(name, func(t *testing.T) {
			in := valid()
			mutate(&in)
			repo := &memoryRepo{}
			_, err := NewCreateOrderUsecase(repo).Execute(context.Background(), in)
			if !errors.Is(err, apperrors.ErrInvalidInput) {
				t.Fatalf("err = %v, want ErrInvalidInput", err)
			}
			if len(repo.orders) != 0 {
				t.Fatal("an invalid order was saved")
			}
		})
	}
}
