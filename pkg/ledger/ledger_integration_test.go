package ledger_test

import (
	"context"
	"fmt"
	"math/rand"
	"strings"
	"sync"
	"testing"

	"github.com/google/uuid"
	"github.com/shopspring/decimal"
	"gorm.io/gorm"

	"gopay/payment-service/migrations"
	"gopay/pkg/ledger"
	"gopay/pkg/testutil"
)

func settle(amount string) []ledger.Posting {
	a := decimal.RequireFromString(amount)
	fee := a.Mul(decimal.RequireFromString("0.02")).Round(2)
	return []ledger.Posting{
		{Account: "gateway:razorpay:receivable", Amount: a, Currency: "INR"},
		{Account: "merchant:payable", Amount: a.Sub(fee).Neg(), Currency: "INR"},
		{Account: "platform:fees", Amount: fee.Neg(), Currency: "INR"},
	}
}

func TestPostIsIdempotent(t *testing.T) {
	db := testutil.Postgres(t, migrations.FS)
	ctx := context.Background()

	posted, err := ledger.Post(ctx, db, "settle:p1", "settle p1", settle("500.00"))
	if err != nil || !posted {
		t.Fatalf("first post: posted=%v err=%v", posted, err)
	}
	// A retry with the same key is a quiet no-op, not an error.
	posted, err = ledger.Post(ctx, db, "settle:p1", "settle p1 again", settle("500.00"))
	if err != nil || posted {
		t.Fatalf("second post: posted=%v err=%v, want posted=false err=nil", posted, err)
	}

	n, _ := ledger.CountByKey(ctx, db, "settle:p1")
	if n != 1 {
		t.Fatalf("transactions for settle:p1 = %d, want 1", n)
	}
	bal, _ := ledger.Balance(ctx, db, "merchant:payable", "INR")
	if !bal.Equal(decimal.RequireFromString("-490.00")) {
		t.Fatalf("merchant balance = %s, want -490.00 (counted once)", bal)
	}
}

// The Go check can be bypassed by anyone with SQL access. The deferred
// trigger cannot: an unbalanced transaction fails at COMMIT.
func TestDatabaseRejectsUnbalancedTransaction(t *testing.T) {
	db := testutil.Postgres(t, migrations.FS)

	id := uuid.New()
	err := db.Transaction(func(tx *gorm.DB) error {
		if err := tx.Exec(`INSERT INTO ledger_transactions (id, idempotency_key, description) VALUES (?, 'raw:1', 'raw')`, id).Error; err != nil {
			return err
		}
		if err := tx.Exec(`INSERT INTO ledger_entries (transaction_id, account, amount, currency) VALUES (?, 'a', 100, 'INR')`, id).Error; err != nil {
			return err
		}
		return tx.Exec(`INSERT INTO ledger_entries (transaction_id, account, amount, currency) VALUES (?, 'b', -99, 'INR')`, id).Error
	})
	if err == nil || !strings.Contains(err.Error(), "unbalanced") {
		t.Fatalf("expected the database to reject the commit as unbalanced, got %v", err)
	}

	var n int64
	db.Raw(`SELECT COUNT(*) FROM ledger_entries`).Scan(&n)
	if n != 0 {
		t.Fatalf("%d legs survived a rejected commit", n)
	}
}

func TestDatabaseRejectsTransactionWithoutLegs(t *testing.T) {
	db := testutil.Postgres(t, migrations.FS)
	err := db.Exec(`INSERT INTO ledger_transactions (id, idempotency_key, description) VALUES (?, 'raw:2', 'no legs')`, uuid.New()).Error
	if err == nil || !strings.Contains(err.Error(), "needs at least 2") {
		t.Fatalf("expected rejection of a leg-less transaction, got %v", err)
	}
}

func TestLedgerIsAppendOnly(t *testing.T) {
	db := testutil.Postgres(t, migrations.FS)
	ctx := context.Background()
	if _, err := ledger.Post(ctx, db, "settle:p2", "settle", settle("100.00")); err != nil {
		t.Fatal(err)
	}
	if err := db.Exec(`UPDATE ledger_entries SET amount = amount * 2`).Error; err == nil {
		t.Fatal("UPDATE on ledger_entries should be refused")
	}
	if err := db.Exec(`DELETE FROM ledger_transactions`).Error; err == nil {
		t.Fatal("DELETE on ledger_transactions should be refused")
	}
}

// Property test: throw many random postings at the ledger from many goroutines
// at once, with lots of deliberate duplicate keys (retries), then check:
//   - Verify finds no violation,
//   - each key was posted exactly once,
//   - every account's balance equals what we compute independently in Go.
func TestPropertyConcurrentRandomPostingsKeepBooksBalanced(t *testing.T) {
	db := testutil.Postgres(t, migrations.FS)
	ctx := context.Background()
	rng := rand.New(rand.NewSource(42)) // fixed seed: a failure is reproducible

	const businessEvents = 300
	type op struct {
		key      string
		postings []ledger.Posting
	}
	ops := make([]op, businessEvents)
	accounts := []string{"gateway:razorpay:receivable", "merchant:payable", "platform:fees", "customer:refunds"}
	for i := range ops {
		ops[i] = op{key: fmt.Sprintf("event:%d", i), postings: randomBalanced(rng, accounts)}
	}

	// Expected balances count each business event once.
	expected := map[string]decimal.Decimal{}
	for _, o := range ops {
		for _, p := range o.postings {
			expected[p.Account] = expected[p.Account].Add(p.Amount)
		}
	}

	// Each event is delivered 1-4 times, in random order, by 40 workers.
	var queue []op
	for _, o := range ops {
		for r := 0; r < 1+rng.Intn(4); r++ {
			queue = append(queue, o)
		}
	}
	rng.Shuffle(len(queue), func(i, j int) { queue[i], queue[j] = queue[j], queue[i] })

	work := make(chan op)
	var wg sync.WaitGroup
	var mu sync.Mutex
	var firstErr error
	postedCount := 0
	for w := 0; w < 40; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for o := range work {
				posted, err := ledger.Post(ctx, db, o.key, "property test", o.postings)
				mu.Lock()
				if err != nil && firstErr == nil {
					firstErr = err
				}
				if posted {
					postedCount++
				}
				mu.Unlock()
			}
		}()
	}
	for _, o := range queue {
		work <- o
	}
	close(work)
	wg.Wait()

	if firstErr != nil {
		t.Fatalf("a post failed: %v", firstErr)
	}
	if postedCount != businessEvents {
		t.Fatalf("posted %d times for %d events (%d deliveries); each must post exactly once",
			postedCount, businessEvents, len(queue))
	}
	violations, err := ledger.Verify(ctx, db)
	if err != nil || len(violations) != 0 {
		t.Fatalf("Verify: err=%v violations=%v", err, violations)
	}
	for account, want := range expected {
		got, err := ledger.Balance(ctx, db, account, "INR")
		if err != nil {
			t.Fatal(err)
		}
		if !got.Equal(want) {
			t.Fatalf("balance of %s = %s, independent recomputation says %s", account, got, want)
		}
	}
}

// randomBalanced builds 2-4 legs on random accounts that sum to zero.
func randomBalanced(rng *rand.Rand, accounts []string) []ledger.Posting {
	legs := 2 + rng.Intn(3)
	postings := make([]ledger.Posting, 0, legs)
	sum := decimal.Zero
	for i := 0; i < legs-1; i++ {
		amt := decimal.New(int64(1+rng.Intn(1_000_000)), -2) // 0.01 .. 10000.00
		if rng.Intn(2) == 0 {
			amt = amt.Neg()
		}
		postings = append(postings, ledger.Posting{Account: accounts[rng.Intn(len(accounts))], Amount: amt, Currency: "INR"})
		sum = sum.Add(amt)
	}
	if sum.IsZero() { // the last leg must not be zero
		postings[0].Amount = postings[0].Amount.Add(decimal.New(1, -2))
		sum = sum.Add(decimal.New(1, -2))
	}
	postings = append(postings, ledger.Posting{Account: accounts[rng.Intn(len(accounts))], Amount: sum.Neg(), Currency: "INR"})
	return postings
}

func TestVerifyIsCleanOnEmptyLedger(t *testing.T) {
	db := testutil.Postgres(t, migrations.FS)
	v, err := ledger.Verify(context.Background(), db)
	if err != nil || len(v) != 0 {
		t.Fatalf("err=%v violations=%v", err, v)
	}
}
