package repository

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/shopspring/decimal"
	"gorm.io/gorm"

	"gopay/payment-service/internal/accounting"
	"gopay/payment-service/internal/entity"
	"gopay/payment-service/migrations"
	"gopay/pkg/apperrors"
	"gopay/pkg/ledger"
	"gopay/pkg/testutil"
)

func setup(t *testing.T) (*GormPaymentRepository, *gorm.DB) {
	db := testutil.Postgres(t, migrations.FS)
	return NewGormPaymentRepository(db, 200), db
}

// newProcessingPayment stores a payment the way the order.created consumer
// does, and returns it with its Razorpay order id.
func newProcessingPayment(t *testing.T, repo *GormPaymentRepository, amount string) entity.Payment {
	t.Helper()
	p := entity.NewPaymentFromOrder(uuid.New(), uuid.New(), decimal.RequireFromString(amount), "INR")
	p.RazorpayOrderID = "order_" + testutil.RandomSuffix()
	created, err := repo.CreateProcessingIfNotExists(context.Background(), p)
	if err != nil || !created {
		t.Fatalf("create payment: created=%v err=%v", created, err)
	}
	return p
}

func count(db *gorm.DB, q string, args ...any) int64 {
	var n int64
	db.Raw(q, args...).Scan(&n)
	return n
}

func TestCreateProcessingIsIdempotentPerOrder(t *testing.T) {
	repo, db := setup(t)
	p := newProcessingPayment(t, repo, "100.00")

	again := entity.NewPaymentFromOrder(p.OrderID, p.CustomerID, p.Amount, "INR") // new id, same order
	again.RazorpayOrderID = "order_other"
	created, err := repo.CreateProcessingIfNotExists(context.Background(), again)
	if err != nil || created {
		t.Fatalf("second create: created=%v err=%v, want false/nil", created, err)
	}
	if n := count(db, `SELECT COUNT(*) FROM payments WHERE order_id = ?`, p.OrderID); n != 1 {
		t.Fatalf("payments for the order = %d, want 1", n)
	}
}

// Razorpay retries a webhook until it gets a 2xx, so the same event id can
// arrive many times. It must change things exactly once.
func TestWebhookReplayIsProcessedOnce(t *testing.T) {
	repo, db := setup(t)
	p := newProcessingPayment(t, repo, "500.00")
	ctx := context.Background()

	applied := 0
	for i := 0; i < 5; i++ {
		ok, err := repo.SettleFromWebhook(ctx, "evt_same", p.RazorpayOrderID, "pay_1")
		if err != nil {
			t.Fatalf("delivery %d: %v", i, err)
		}
		if ok {
			applied++
		}
	}
	if applied != 1 {
		t.Fatalf("applied %d times, want 1", applied)
	}

	got, _ := repo.FindByOrderID(ctx, p.OrderID)
	if got.Status != entity.PaymentStatusCompleted || got.Version != 2 {
		t.Fatalf("payment = %s v%d, want completed v2 (version bumped once)", got.Status, got.Version)
	}
	if n := count(db, `SELECT COUNT(*) FROM outbox_events WHERE aggregate_id = ? AND event_type = 'payment.settled.v1'`, p.OrderID); n != 1 {
		t.Fatalf("payment.settled events = %d, want 1", n)
	}
	if n, _ := ledger.CountByKey(ctx, db, accounting.SettleKey(p.ID)); n != 1 {
		t.Fatalf("ledger settlements = %d, want 1", n)
	}
	bal, _ := ledger.Balance(ctx, db, accounting.AccountMerchantPayable, "INR")
	if !bal.Equal(decimal.RequireFromString("-490")) {
		t.Fatalf("merchant balance = %s, want -490", bal)
	}
}

// Optimistic-lock storm: 50 goroutines deliver 50 DIFFERENT event ids for
// the same payment at the same moment (Razorpay can send payment.captured
// and order.paid-style duplicates with different ids). The WHERE
// status='processing' compare-and-set lets exactly one win.
func TestConcurrentWebhooksSettleExactlyOnce(t *testing.T) {
	repo, db := setup(t)
	p := newProcessingPayment(t, repo, "250.00")
	ctx := context.Background()

	var wg sync.WaitGroup
	var mu sync.Mutex
	applied, errs := 0, 0
	start := make(chan struct{})
	for i := 0; i < 50; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-start // release all goroutines at once
			ok, err := repo.SettleFromWebhook(ctx, fmt.Sprintf("evt_%d", i), p.RazorpayOrderID, "pay_x")
			mu.Lock()
			defer mu.Unlock()
			if err != nil {
				errs++
			}
			if ok {
				applied++
			}
		}(i)
	}
	close(start)
	wg.Wait()

	if applied != 1 || errs != 0 {
		t.Fatalf("applied=%d errors=%d, want 1 and 0", applied, errs)
	}
	if n, _ := ledger.CountByKey(ctx, db, accounting.SettleKey(p.ID)); n != 1 {
		t.Fatalf("ledger settlements = %d, want 1", n)
	}
	if n := count(db, `SELECT COUNT(*) FROM outbox_events WHERE aggregate_id = ?`, p.OrderID); n != 1 {
		t.Fatalf("outbox events = %d, want 1", n)
	}
	v, _ := ledger.Verify(ctx, db)
	if len(v) != 0 {
		t.Fatalf("ledger violations: %v", v)
	}
}

// captured, then failed for the same payment: a contradiction. The second
// webhook must fail loudly (so Razorpay keeps retrying and a human looks),
// and roll back completely, including its inbox row.
func TestContradictoryWebhookIsAConflictAndRollsBack(t *testing.T) {
	repo, db := setup(t)
	p := newProcessingPayment(t, repo, "100.00")
	ctx := context.Background()

	if _, err := repo.SettleFromWebhook(ctx, "evt_ok", p.RazorpayOrderID, "pay_1"); err != nil {
		t.Fatal(err)
	}
	_, err := repo.FailFromWebhook(ctx, "evt_contradiction", p.RazorpayOrderID, "declined")
	if !errors.Is(err, apperrors.ErrConflict) {
		t.Fatalf("err = %v, want ErrConflict", err)
	}
	if n := count(db, `SELECT COUNT(*) FROM webhook_events WHERE event_id = 'evt_contradiction'`); n != 0 {
		t.Fatal("the inbox row of a rolled-back webhook was kept")
	}
	got, _ := repo.FindByOrderID(ctx, p.OrderID)
	if got.Status != entity.PaymentStatusCompleted {
		t.Fatalf("status = %s, want completed", got.Status)
	}
}

func TestFailedPaymentMovesNoMoney(t *testing.T) {
	repo, db := setup(t)
	p := newProcessingPayment(t, repo, "100.00")
	ctx := context.Background()

	ok, err := repo.FailFromWebhook(ctx, "evt_fail", p.RazorpayOrderID, "card declined")
	if err != nil || !ok {
		t.Fatalf("ok=%v err=%v", ok, err)
	}
	if n := count(db, `SELECT COUNT(*) FROM ledger_entries`); n != 0 {
		t.Fatalf("ledger has %d legs after a failed payment, want 0", n)
	}
	if n := count(db, `SELECT COUNT(*) FROM outbox_events WHERE event_type = 'payment.failed.v1'`); n != 1 {
		t.Fatalf("payment.failed events = %d, want 1", n)
	}
}

// A signed webhook for an order we never stored (for example the orphan
// Razorpay order from a crash) is acknowledged and recorded, but changes
// nothing.
func TestWebhookForUnknownOrderIsAcknowledged(t *testing.T) {
	repo, db := setup(t)
	ok, err := repo.SettleFromWebhook(context.Background(), "evt_orphan", "order_never_seen", "pay_1")
	if err != nil || ok {
		t.Fatalf("ok=%v err=%v, want false/nil", ok, err)
	}
	if n := count(db, `SELECT COUNT(*) FROM webhook_events WHERE event_id = 'evt_orphan'`); n != 1 {
		t.Fatal("expected the inbox to remember the orphan event")
	}
}

func TestRiskProfileSummarisesHistory(t *testing.T) {
	repo, db := setup(t)
	ctx := context.Background()
	customer := uuid.New()
	now := time.Now().UTC()

	// 3 old payments (100, 200, 300) and 2 in the last 10 minutes (400, 500).
	for i, minutesAgo := range []int{120, 90, 60, 5, 2} {
		p := entity.NewPaymentFromOrder(uuid.New(), customer, decimal.NewFromInt(int64(100*(i+1))), "INR")
		p.CreatedAt = now.Add(-time.Duration(minutesAgo) * time.Minute)
		if _, err := repo.CreateProcessingIfNotExists(ctx, p); err != nil {
			t.Fatal(err)
		}
	}
	_ = db

	prof, err := repo.RiskProfile(ctx, customer, now)
	if err != nil {
		t.Fatal(err)
	}
	if prof.PriorPayments != 5 || prof.RecentPayments != 2 {
		t.Fatalf("prior=%d recent=%d, want 5 and 2", prof.PriorPayments, prof.RecentPayments)
	}
	if !prof.MeanAmount.Equal(decimal.NewFromInt(300)) {
		t.Fatalf("mean = %s, want 300", prof.MeanAmount)
	}
	// population stddev of 100..500 is sqrt(20000) ≈ 141.42
	if sd := prof.StdDevAmount.Round(2); !sd.Equal(decimal.RequireFromString("141.42")) {
		t.Fatalf("stddev = %s, want 141.42", sd)
	}

	empty, _ := repo.RiskProfile(ctx, uuid.New(), now)
	if empty.PriorPayments != 0 || empty.HasAmountStatistic {
		t.Fatalf("new customer profile = %+v", empty)
	}
}
