package repository

import (
	"context"
	"errors"
	"sync"
	"testing"

	"github.com/google/uuid"
	"github.com/shopspring/decimal"

	"gopay/order-service/internal/entity"
	"gopay/order-service/migrations"
	"gopay/pkg/apperrors"
	"gopay/pkg/testutil"
)

func newOrder() entity.Order {
	return entity.NewOrder(uuid.New(), uuid.New(), decimal.RequireFromString("500.00"), "INR")
}

// The transactional outbox in one test: the order and its event are written
// together.
func TestCreateWritesOrderAndOutboxEventTogether(t *testing.T) {
	db := testutil.Postgres(t, migrations.FS)
	repo := NewGormOrderRepository(db)
	o := newOrder()

	if err := repo.Create(context.Background(), o); err != nil {
		t.Fatal(err)
	}
	var events []struct {
		EventType string
		Published bool
	}
	db.Raw(`SELECT event_type, published FROM outbox_events WHERE aggregate_id = ?`, o.ID).Scan(&events)
	if len(events) != 1 || events[0].EventType != entity.OrderCreatedEventType || events[0].Published {
		t.Fatalf("outbox = %+v, want one unpublished order.created.v1", events)
	}
}

// If the outbox insert fails, the order insert must roll back too.
func TestCreateRollsBackOrderWhenOutboxInsertFails(t *testing.T) {
	db := testutil.Postgres(t, migrations.FS)
	repo := NewGormOrderRepository(db)
	// Sabotage the outbox table so its INSERT fails.
	if err := db.Exec(`ALTER TABLE outbox_events ADD CONSTRAINT always_fail CHECK (false) NOT VALID`).Error; err != nil {
		t.Fatal(err)
	}
	o := newOrder()
	if err := repo.Create(context.Background(), o); err == nil {
		t.Fatal("expected Create to fail")
	}
	var n int64
	db.Raw(`SELECT COUNT(*) FROM orders WHERE id = ?`, o.ID).Scan(&n)
	if n != 0 {
		t.Fatal("an order was saved without its event")
	}
}

// 50 duplicate payment.settled deliveries at once: one flips the order, the
// other 49 see "already confirmed" and return (false, nil). No errors, and
// the version goes up exactly once.
func TestConcurrentConfirmFlipsOnce(t *testing.T) {
	db := testutil.Postgres(t, migrations.FS)
	repo := NewGormOrderRepository(db)
	o := newOrder()
	if err := repo.Create(context.Background(), o); err != nil {
		t.Fatal(err)
	}

	var wg sync.WaitGroup
	var mu sync.Mutex
	updated, errs := 0, 0
	start := make(chan struct{})
	for i := 0; i < 50; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			ok, err := repo.MarkConfirmed(context.Background(), o.ID)
			mu.Lock()
			defer mu.Unlock()
			if err != nil {
				errs++
			}
			if ok {
				updated++
			}
		}()
	}
	close(start)
	wg.Wait()

	if updated != 1 || errs != 0 {
		t.Fatalf("updated=%d errors=%d, want 1 and 0", updated, errs)
	}
	got, _ := repo.FindByID(context.Background(), o.ID)
	if got.Status != entity.OrderStatusConfirmed || got.Version != 2 {
		t.Fatalf("order = %s v%d, want confirmed v2", got.Status, got.Version)
	}
}

func TestStateMachineRejectsContradictions(t *testing.T) {
	db := testutil.Postgres(t, migrations.FS)
	repo := NewGormOrderRepository(db)
	ctx := context.Background()
	o := newOrder()
	_ = repo.Create(ctx, o)

	if ok, err := repo.MarkConfirmed(ctx, o.ID); !ok || err != nil {
		t.Fatalf("confirm: %v %v", ok, err)
	}
	if _, err := repo.MarkCancelled(ctx, o.ID); !errors.Is(err, apperrors.ErrConflict) {
		t.Fatalf("cancel after confirm: err = %v, want ErrConflict", err)
	}
	if _, err := repo.MarkConfirmed(ctx, uuid.New()); !errors.Is(err, apperrors.ErrNotFound) {
		t.Fatalf("confirm unknown order: err = %v, want ErrNotFound", err)
	}
}
