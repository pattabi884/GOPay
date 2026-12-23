package migrate_test

import (
	"context"
	"testing"
	"testing/fstest"

	"gopay/pkg/migrate"
	"gopay/pkg/testutil"
)

func TestUpAppliesOnceAndInOrder(t *testing.T) {
	db := testutil.Postgres(t, nil)
	sqlDB, _ := db.DB()

	files := fstest.MapFS{
		"0000001_a.up.sql":   {Data: []byte(`CREATE TABLE things (id INT PRIMARY KEY);`)},
		"0000001_a.down.sql": {Data: []byte(`DROP TABLE things;`)},
		// 2 depends on 1 existing, so this also proves the order.
		"0000002_b.up.sql": {Data: []byte(`INSERT INTO things (id) VALUES (1);`)},
	}

	applied, err := migrate.Up(context.Background(), sqlDB, files)
	if err != nil {
		t.Fatalf("first Up: %v", err)
	}
	if len(applied) != 2 || applied[0] != "0000001_a" || applied[1] != "0000002_b" {
		t.Fatalf("applied = %v, want [0000001_a 0000002_b]", applied)
	}

	// Running again must be a no-op: otherwise the INSERT would hit the
	// primary key and fail.
	applied, err = migrate.Up(context.Background(), sqlDB, files)
	if err != nil {
		t.Fatalf("second Up: %v", err)
	}
	if len(applied) != 0 {
		t.Fatalf("second Up applied %v, want nothing", applied)
	}
}

func TestFailedMigrationIsNotRecorded(t *testing.T) {
	db := testutil.Postgres(t, nil)
	sqlDB, _ := db.DB()

	files := fstest.MapFS{
		"0000001_bad.up.sql": {Data: []byte(`CREATE TABLE ok (id INT); SELECT * FROM does_not_exist;`)},
	}
	if _, err := migrate.Up(context.Background(), sqlDB, files); err == nil {
		t.Fatal("expected the broken migration to fail")
	}

	var n int
	sqlDB.QueryRow(`SELECT COUNT(*) FROM schema_migrations`).Scan(&n)
	if n != 0 {
		t.Fatalf("schema_migrations has %d rows, want 0", n)
	}
	// The CREATE TABLE in the same file rolled back too.
	var exists bool
	sqlDB.QueryRow(`SELECT to_regclass('ok') IS NOT NULL`).Scan(&exists)
	if exists {
		t.Fatal("half of a failed migration was left behind")
	}
}
