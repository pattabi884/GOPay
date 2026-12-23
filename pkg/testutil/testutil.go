// Package testutil gives integration tests a real, throwaway Postgres database
// and a Redis client.
//
// Integration tests only run when the environment points at real servers:
//
//	GOPAY_TEST_POSTGRES_DSN=postgres://gopay:gopay@127.0.0.1:55432/postgres?sslmode=disable
//	GOPAY_TEST_REDIS_ADDR=127.0.0.1:6379
//
// `make test-integration` sets both after `make up`. Plain `go test ./...`
// skips these tests, so unit tests stay fast and need no Docker.
package testutil

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"io/fs"
	"net/url"
	"os"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"gorm.io/driver/postgres"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"

	"gopay/pkg/migrate"
)

const (
	PostgresEnv = "GOPAY_TEST_POSTGRES_DSN"
	RedisEnv    = "GOPAY_TEST_REDIS_ADDR"
)

// RandomSuffix returns a short random hex string for unique names.
func RandomSuffix() string {
	b := make([]byte, 4)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}

// Postgres creates a brand-new database, runs the given migrations on it and
// returns a GORM handle. The database is dropped when the test ends.
func Postgres(t testing.TB, migrations fs.FS) *gorm.DB {
	t.Helper()
	adminDSN := os.Getenv(PostgresEnv)
	if adminDSN == "" {
		t.Skipf("integration test: set %s to run it (see Makefile: test-integration)", PostgresEnv)
	}

	admin, err := gorm.Open(postgres.Open(adminDSN), &gorm.Config{Logger: logger.Discard})
	if err != nil {
		t.Fatalf("connect admin postgres: %v", err)
	}
	adminSQL, _ := admin.DB()

	dbName := "gopay_test_" + RandomSuffix()
	if err := admin.Exec("CREATE DATABASE " + dbName).Error; err != nil {
		t.Fatalf("create test database: %v", err)
	}

	u, err := url.Parse(adminDSN)
	if err != nil {
		t.Fatalf("parse %s: %v", PostgresEnv, err)
	}
	u.Path = "/" + dbName
	db, err := gorm.Open(postgres.Open(u.String()), &gorm.Config{Logger: logger.Discard})
	if err != nil {
		t.Fatalf("connect test database: %v", err)
	}
	sqlDB, _ := db.DB()
	sqlDB.SetMaxOpenConns(60)

	if migrations != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		if _, err := migrate.Up(ctx, sqlDB, migrations); err != nil {
			t.Fatalf("migrate test database: %v", err)
		}
	}

	t.Cleanup(func() {
		_ = sqlDB.Close()
		_ = admin.Exec(fmt.Sprintf("DROP DATABASE IF EXISTS %s WITH (FORCE)", dbName)).Error
		_ = adminSQL.Close()
	})
	return db
}

// Redis returns a client for the test Redis server. Use unique key names
// (for example with RandomSuffix) because packages run in parallel.
func Redis(t testing.TB) *redis.Client {
	t.Helper()
	addr := os.Getenv(RedisEnv)
	if addr == "" {
		t.Skipf("integration test: set %s to run it", RedisEnv)
	}
	client := redis.NewClient(&redis.Options{Addr: addr})
	if err := client.Ping(context.Background()).Err(); err != nil {
		t.Fatalf("ping redis: %v", err)
	}
	t.Cleanup(func() { _ = client.Close() })
	return client
}
