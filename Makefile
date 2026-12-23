.PHONY: up down topics test test-integration chaos lint build run-order run-payment run-audit run-fake demo psql-payment

# Fake credentials for local runs. The payment service talks to the fake
# Razorpay in tools/fakerazorpay, never to the real one.
export RAZORPAY_WEBHOOK_SECRET ?= dev_webhook_secret
export RAZORPAY_KEY_ID ?= rzp_test_fake
export RAZORPAY_KEY_SECRET ?= fake_key_secret

TEST_ENV = GOPAY_TEST_POSTGRES_DSN='postgres://gopay:gopay@127.0.0.1:55432/postgres?sslmode=disable' \
           GOPAY_TEST_REDIS_ADDR=127.0.0.1:6379

TOPICS = order.created payment.settled payment.failed audit.dlq audit.dlq.parked

## Start Postgres x3, Redis and Redpanda, and wait until they are healthy.
up:
	docker compose up -d --wait
	$(MAKE) topics

down:
	docker compose down

## Create the Kafka topics (3 partitions each). Safe to run twice.
topics:
	@for t in $(TOPICS); do docker exec gopay-redpanda rpk topic create $$t -p 3 >/dev/null 2>&1 || true; done
	@docker exec gopay-redpanda rpk topic list

## Unit tests only: no Docker needed. Integration tests skip themselves.
test:
	go test ./...

## Unit + integration tests against the real databases (needs `make up`).
test-integration:
	$(TEST_ENV) go test -race -count=1 ./...

## Fault-injection harness: crash every service at every named point and
## prove the system converges (needs `make up`). Writes docs/CONVERGENCE.md.
chaos:
	go run ./tools/chaos -out docs/CONVERGENCE.md

lint:
	golangci-lint run ./...

build:
	go build ./...

## Run each piece in its own terminal.
run-fake:
	go run ./tools/fakerazorpay
run-order:
	go run ./order-service/cmd
run-payment:
	go run ./payment-service/cmd
run-audit:
	go run ./audit-service/cmd

psql-payment:
	docker exec -it gopay-postgres-payment psql -U gopay -d gopay_payment
