package outbox

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"gorm.io/gorm"

	"gopay/order-service/migrations"
	"gopay/pkg/testutil"
)

type recordingPublisher struct {
	mu     sync.Mutex
	ids    []int64
	failOn int64 // return an error when asked to publish this id (once)
}

func (p *recordingPublisher) Publish(_ context.Context, e Event) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if e.ID == p.failOn {
		p.failOn = 0
		return errors.New("kafka is down")
	}
	p.ids = append(p.ids, e.ID)
	return nil
}

func (p *recordingPublisher) published() []int64 {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]int64(nil), p.ids...)
}

func newTestRelay(t *testing.T, db *gorm.DB, pub Publisher) *Relay {
	t.Helper()
	return NewRelay(RelayConfig{
		ServiceName: "test-" + testutil.RandomSuffix(), // own Redis cursor key
		DB:          db,
		Redis:       testutil.Redis(t),
		Publisher:   pub,
		Logger:      slog.New(slog.NewTextHandler(io.Discard, nil)),
		SweepGrace:  time.Millisecond,
	})
}

func insertOutbox(t *testing.T, db *gorm.DB) int64 {
	t.Helper()
	var id int64
	err := db.Raw(`INSERT INTO outbox_events (aggregate_id, event_type, payload, created_at)
	               VALUES (?, 'order.created.v1', '{}', NOW()) RETURNING id`, uuid.New()).Scan(&id).Error
	if err != nil {
		t.Fatal(err)
	}
	return id
}

func unpublishedCount(t *testing.T, db *gorm.DB) int64 {
	var n int64
	db.Raw(`SELECT COUNT(*) FROM outbox_events WHERE published = FALSE`).Scan(&n)
	return n
}

func TestRelayPublishesInOrderAndAdvancesCursor(t *testing.T) {
	db := testutil.Postgres(t, migrations.FS)
	pub := &recordingPublisher{}
	relay := newTestRelay(t, db, pub)
	ctx := context.Background()

	a, b, c := insertOutbox(t, db), insertOutbox(t, db), insertOutbox(t, db)
	if err := relay.publishBatch(ctx); err != nil {
		t.Fatal(err)
	}

	got := pub.published()
	if len(got) != 3 || got[0] != a || got[1] != b || got[2] != c {
		t.Fatalf("published %v, want [%d %d %d]", got, a, b, c)
	}
	cursor, _ := relay.loadCursor(ctx)
	if cursor != c {
		t.Fatalf("cursor = %d, want %d", cursor, c)
	}
	if n := unpublishedCount(t, db); n != 0 {
		t.Fatalf("%d rows still unpublished", n)
	}

	// A second poll finds nothing new and publishes nothing.
	_ = relay.publishBatch(ctx)
	if len(pub.published()) != 3 {
		t.Fatalf("second poll republished: %v", pub.published())
	}
}

// Kafka fails halfway through a batch. The relay stops at the failed event,
// keeps its cursor before it, and the next poll carries on from there.
func TestRelayResumesAfterPublishFailure(t *testing.T) {
	db := testutil.Postgres(t, migrations.FS)
	a, b, c := insertOutbox(t, db), insertOutbox(t, db), insertOutbox(t, db)
	pub := &recordingPublisher{failOn: b}
	relay := newTestRelay(t, db, pub)
	ctx := context.Background()

	if err := relay.publishBatch(ctx); err == nil {
		t.Fatal("expected the batch to report the Kafka failure")
	}
	if got := pub.published(); len(got) != 1 || got[0] != a {
		t.Fatalf("after failure published %v, want only [%d]", got, a)
	}
	cursor, _ := relay.loadCursor(ctx)
	if cursor != a {
		t.Fatalf("cursor = %d, want %d", cursor, a)
	}

	if err := relay.publishBatch(ctx); err != nil {
		t.Fatal(err)
	}
	got := pub.published()
	if len(got) != 3 || got[1] != b || got[2] != c {
		t.Fatalf("after resume published %v, want [%d %d %d]", got, a, b, c)
	}
}

// The bug the laggard sweep exists for, reproduced step by step:
//
//	tx A inserts row N   (not committed yet)
//	tx B inserts row N+1 and commits
//	relay publishes N+1, cursor = N+1
//	tx A commits         row N is now visible, but N < cursor
//	relay's cursor query never sees N again: STRANDED
//	sweep (ignores the cursor) finds N and publishes it
func TestLaggardSweepRescuesEventStrandedByOutOfOrderCommit(t *testing.T) {
	db := testutil.Postgres(t, migrations.FS)
	pub := &recordingPublisher{}
	relay := newTestRelay(t, db, pub)
	ctx := context.Background()

	txA := db.Begin()
	var slowID int64
	if err := txA.Raw(`INSERT INTO outbox_events (aggregate_id, event_type, payload, created_at)
	                   VALUES (?, 'order.created.v1', '{}', NOW()) RETURNING id`, uuid.New()).Scan(&slowID).Error; err != nil {
		t.Fatal(err)
	}
	fastID := insertOutbox(t, db) // tx B: commits immediately
	if fastID <= slowID {
		t.Fatalf("expected fast id %d > slow id %d", fastID, slowID)
	}

	if err := relay.publishBatch(ctx); err != nil {
		t.Fatal(err)
	}
	if err := txA.Commit().Error; err != nil {
		t.Fatal(err)
	}

	if err := relay.publishBatch(ctx); err != nil {
		t.Fatal(err)
	}
	if got := pub.published(); len(got) != 1 || got[0] != fastID {
		t.Fatalf("cursor path published %v; it should only have seen %d (the bug)", got, fastID)
	}
	if unpublishedCount(t, db) != 1 {
		t.Fatal("expected exactly one stranded row before the sweep")
	}

	time.Sleep(5 * time.Millisecond) // older than SweepGrace
	if err := relay.publishSweep(ctx); err != nil {
		t.Fatal(err)
	}
	got := pub.published()
	if len(got) != 2 || got[1] != slowID {
		t.Fatalf("after sweep published %v, want the stranded %d last", got, slowID)
	}
	if n := unpublishedCount(t, db); n != 0 {
		t.Fatalf("%d rows still unpublished after the sweep", n)
	}
}
