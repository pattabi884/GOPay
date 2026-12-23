package repository

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/google/uuid"

	"gopay/audit-service/internal/entity"
	"gopay/audit-service/migrations"
	"gopay/pkg/testutil"
)

func TestAppendIgnoresDuplicateDelivery(t *testing.T) {
	repo := NewGormAuditRepository(testutil.Postgres(t, migrations.FS))
	ctx := context.Background()
	ev := entity.NewAuditEvent(7, "order.created.v1", "order.created", uuid.New(), json.RawMessage(`{}`))

	first, err := repo.Append(ctx, ev)
	if err != nil || !first {
		t.Fatalf("first append: %v %v", first, err)
	}
	second, err := repo.Append(ctx, ev)
	if err != nil || second {
		t.Fatalf("duplicate append: recorded=%v err=%v, want false/nil", second, err)
	}
}

func TestListPagesWithKeyset(t *testing.T) {
	repo := NewGormAuditRepository(testutil.Postgres(t, migrations.FS))
	ctx := context.Background()
	order := uuid.New()
	for i := int64(1); i <= 5; i++ {
		_, _ = repo.Append(ctx, entity.NewAuditEvent(i, "order.created.v1", "order.created", order, json.RawMessage(`{}`)))
	}
	_, _ = repo.Append(ctx, entity.NewAuditEvent(99, "order.created.v1", "order.created", uuid.New(), json.RawMessage(`{}`)))

	page1, _ := repo.List(ctx, &order, 0, 3)
	page2, _ := repo.List(ctx, &order, page1[len(page1)-1].ID, 3)
	if len(page1) != 3 || len(page2) != 2 {
		t.Fatalf("pages of %d and %d, want 3 and 2", len(page1), len(page2))
	}
	if page2[0].EventID != 4 {
		t.Fatalf("second page starts at event %d, want 4", page2[0].EventID)
	}
}

func TestDeadLetterStoredOncePerDLQPosition(t *testing.T) {
	repo := NewGormAuditRepository(testutil.Postgres(t, migrations.FS))
	ctx := context.Background()
	dl := entity.DeadLetter{DLQPartition: 0, DLQOffset: 12, Consumer: "payment.order_created",
		OriginalTopic: "order.created", Reason: "INVALID_PAYLOAD", Error: "bad json", Body: json.RawMessage(`{}`)}

	a, _ := repo.AppendDeadLetter(ctx, dl)
	b, _ := repo.AppendDeadLetter(ctx, dl)
	if !a || b {
		t.Fatalf("stored=%v then %v, want true then false", a, b)
	}
	list, _ := repo.ListDeadLetters(ctx, 10)
	if len(list) != 1 || list[0].Reason != "INVALID_PAYLOAD" {
		t.Fatalf("dead letters = %+v", list)
	}
}
