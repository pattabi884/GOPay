package usecase

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/shopspring/decimal"

	"gopay/payment-service/internal/entity"
	"gopay/payment-service/internal/gateway"
	"gopay/payment-service/internal/risk"
	"gopay/pkg/apperrors"
)

// Hand-written fakes. In Go you rarely need a mocking library: the usecase
// asks for small interfaces, and a struct with the same methods satisfies
// them. (Python would use duck typing or unittest.mock for the same job.)
type fakeRepo struct {
	exists  bool
	profile risk.Profile
	saved   []entity.Payment
}

func (f *fakeRepo) CreateProcessingIfNotExists(_ context.Context, p entity.Payment) (bool, error) {
	f.saved = append(f.saved, p)
	return true, nil
}
func (f *fakeRepo) ExistsForOrder(context.Context, uuid.UUID) (bool, error) { return f.exists, nil }
func (f *fakeRepo) RiskProfile(context.Context, uuid.UUID, time.Time) (risk.Profile, error) {
	return f.profile, nil
}

type fakeGateway struct {
	calls int
	err   error
}

func (g *fakeGateway) CreateOrder(context.Context, decimal.Decimal, string, string) (gateway.CreateOrderResult, error) {
	g.calls++
	if g.err != nil {
		return gateway.CreateOrderResult{}, g.err
	}
	return gateway.CreateOrderResult{ProviderOrderID: "order_fake_1", Status: "created"}, nil
}

func input() CreatePaymentFromOrderInput {
	return CreatePaymentFromOrderInput{
		OrderID: uuid.New(), CustomerID: uuid.New(),
		Amount: decimal.RequireFromString("500.00"), Currency: "inr",
	}
}

func TestCreatesGatewayOrderThenSavesProcessingPayment(t *testing.T) {
	repo, gw := &fakeRepo{}, &fakeGateway{}
	res, err := NewCreatePaymentFromOrderUsecase(repo, gw).Execute(context.Background(), input())
	if err != nil {
		t.Fatal(err)
	}
	if !res.Created || gw.calls != 1 || len(repo.saved) != 1 {
		t.Fatalf("created=%v gateway calls=%d saved=%d", res.Created, gw.calls, len(repo.saved))
	}
	p := repo.saved[0]
	if p.Status != entity.PaymentStatusProcessing || p.RazorpayOrderID != "order_fake_1" || p.Currency != "INR" {
		t.Fatalf("saved payment = %+v", p)
	}
}

// Razorpay first, database second: if Razorpay fails we store nothing, and
// Kafka will redeliver the order so we try again.
func TestGatewayFailureSavesNothing(t *testing.T) {
	repo, gw := &fakeRepo{}, &fakeGateway{err: errors.New("razorpay timeout")}
	_, err := NewCreatePaymentFromOrderUsecase(repo, gw).Execute(context.Background(), input())
	if err == nil {
		t.Fatal("expected an error")
	}
	if len(repo.saved) != 0 {
		t.Fatal("a payment was saved even though Razorpay failed")
	}
}

func TestRedeliveryDoesNotCallGatewayAgain(t *testing.T) {
	repo, gw := &fakeRepo{exists: true}, &fakeGateway{}
	res, err := NewCreatePaymentFromOrderUsecase(repo, gw).Execute(context.Background(), input())
	if err != nil || res.Created || gw.calls != 0 {
		t.Fatalf("err=%v created=%v gateway calls=%d, want nil/false/0", err, res.Created, gw.calls)
	}
}

func TestInvalidInput(t *testing.T) {
	for name, mutate := range map[string]func(*CreatePaymentFromOrderInput){
		"zero amount":   func(in *CreatePaymentFromOrderInput) { in.Amount = decimal.Zero },
		"bad currency":  func(in *CreatePaymentFromOrderInput) { in.Currency = "RUPEES" },
		"missing order": func(in *CreatePaymentFromOrderInput) { in.OrderID = uuid.Nil },
	} {
		t.Run(name, func(t *testing.T) {
			in := input()
			mutate(&in)
			_, err := NewCreatePaymentFromOrderUsecase(&fakeRepo{}, &fakeGateway{}).Execute(context.Background(), in)
			if !errors.Is(err, apperrors.ErrInvalidInput) {
				t.Fatalf("err = %v, want ErrInvalidInput", err)
			}
		})
	}
}

func TestRiskIsAssessedAndStored(t *testing.T) {
	repo := &fakeRepo{profile: risk.Profile{PriorPayments: 5, RecentPayments: 4,
		MeanAmount: decimal.NewFromInt(100), StdDevAmount: decimal.NewFromInt(10), HasAmountStatistic: true}}
	uc := NewCreatePaymentFromOrderUsecase(repo, &fakeGateway{})
	uc.now = func() time.Time { return time.Date(2026, 12, 23, 8, 0, 0, 0, time.UTC) } // 13:30 IST

	res, err := uc.Execute(context.Background(), input()) // ₹500 vs usual ₹100, and a burst
	if err != nil {
		t.Fatal(err)
	}
	if !res.Risk.Flagged || !repo.saved[0].Risk.Flagged {
		t.Fatalf("expected a flagged payment, got %+v", res.Risk)
	}
}
