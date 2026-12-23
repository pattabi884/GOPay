# Gopay

> A Go microservices payment platform where correctness is **proven, not hoped for**: a transactional outbox, a Razorpay webhook saga, a double-entry ledger the database itself keeps balanced, and a fault-injection harness that crashes the services at 14 points in the flow and shows the money still ends up right.

New here, or coming back after a while? Start with **[docs/GUIDE.md](docs/GUIDE.md)**: a slow, plain-words tour of every pattern in this repo, with diagrams, the exact files, commands to watch each pattern work, and exercises.

---

## What it does

A customer places an order. The order service records it and announces `order.created`. The payment service creates a Razorpay order for it and waits. When Razorpay's webhook says the money was captured, the payment service flips the payment to `completed`, posts the money movement to its ledger, and announces `payment.settled`. The order service confirms the order. The audit service keeps an immutable copy of every event.

```
                 POST /orders
                      │
              ┌───────▼────────┐  order.created   ┌──────────────────┐   POST /v1/orders   ┌───────────────┐
              │ order-service  │ ───────────────► │ payment-service  │ ──────────────────► │   Razorpay    │
              │     :8081      │                  │      :8082       │ ◄────────────────── │ (or the fake) │
              │                │ ◄─────────────── │                  │   signed webhook    └───────────────┘
              └───────┬────────┘ payment.settled  └────────┬─────────┘
                      │          payment.failed            │
                      └──────────────┐      ┌──────────────┘
                                     ▼      ▼
                               ┌──────────────────┐
                               │  audit-service   │   every event + every dead letter
                               │      :8083       │
                               └──────────────────┘

Kafka (Redpanda) carries the events. Each service owns its own Postgres database.
Redis holds the outbox relay's cursor.
```

## The patterns, and where they live

| Pattern | What it guarantees | Code |
|---|---|---|
| Transactional outbox + cursor relay + laggard sweep | A business change and its event are committed together; no event is ever lost, even when transactions commit out of order | `pkg/outbox/relay.go`, `order-service/internal/repository/gorm_order_repository.go` |
| Saga (choreography) | Order and payment reach matching final states without a distributed transaction | the consumers in each service |
| Idempotent consumers | At-least-once delivery, exactly-once effect (`ON CONFLICT DO NOTHING`, compare-and-set updates, unique keys) | repositories in every service |
| Webhook inbox | A Razorpay retry of the same event changes nothing | `payment-service/internal/repository/gorm_payment_repository.go` (`webhook_events`) |
| HMAC webhook verification | Only Razorpay can tell us a payment succeeded | `payment-service/internal/middleware/verify_razorpay.go` |
| Gateway port + adapter | The usecase doesn't know Razorpay exists; tests use a fake | `payment-service/internal/gateway/` |
| Double-entry ledger | Balances can't drift; a payment can be settled once; the database rejects unbalanced or edited entries | `pkg/ledger/`, `payment-service/migrations/0000005_create_ledger.up.sql`, `payment-service/internal/accounting/` |
| Rule-based risk flags | Every payment gets an explainable score; flags never block | `payment-service/internal/risk/` |
| Retry + dead-letter queue | A poison message can't stall a partition; nothing is silently dropped | `pkg/kafkax/consumer.go`, `audit-service` (`dead_letters`) |
| Fault injection | Crash safety is demonstrated, not claimed | `pkg/faultpoint/`, `tools/chaos/`, [docs/CONVERGENCE.md](docs/CONVERGENCE.md) |

## Run it

Needs Docker and Go 1.26+.

```bash
make up                  # Postgres x3, Redis, Redpanda, and the Kafka topics
make test                # unit tests (no Docker needed)
make test-integration    # unit + integration tests against the real databases
make chaos               # crash every service at every fault point; writes docs/CONVERGENCE.md
```

To click through it yourself, open four terminals:

```bash
make run-fake      # fake Razorpay on :9000
make run-payment   # :8082
make run-order     # :8081
make run-audit     # :8083
```

Then:

```bash
# 1. Place an order
curl -s -X POST http://localhost:8081/orders -H 'Content-Type: application/json' \
  -d '{"customer_id":"11111111-1111-1111-1111-111111111111","product_id":"22222222-2222-2222-2222-222222222222","amount":"500.00","currency":"INR"}'

# 2. See the payment it started (copy razorpay_order_id)
curl -s http://localhost:8082/payments/<order id>

# 3. Pretend the customer paid. copies=3 sends the same webhook three times.
curl -s -X POST http://localhost:9000/dev/orders/<razorpay order id>/pay -d '{"outcome":"captured","copies":3}'

# 4. Watch it land
curl -s http://localhost:8081/orders/<order id>              # status: confirmed
curl -s http://localhost:8082/ledger/balances                # 500 / -490 / -10
curl -s http://localhost:8082/ledger/verify                  # {"ok":true,"violations":[]}
curl -s "http://localhost:8083/audit/events?aggregate_id=<order id>"
```

## HTTP endpoints

| Service | Endpoint | |
|---|---|---|
| order | `POST /orders`, `GET /orders/:id`, `GET /healthz/live` | |
| payment | `POST /webhooks/razorpay` | HMAC-verified |
| payment | `GET /payments/:order_id` | includes `razorpay_order_id` and the risk assessment |
| payment | `GET /ledger/verify`, `GET /ledger/balances` | |
| audit | `GET /audit/events?aggregate_id=&after_id=&limit=`, `GET /audit/dead-letters` | keyset pagination |
| fake Razorpay | `POST /v1/orders`, `POST /dev/orders/:id/pay`, `GET /dev/orders?receipt=` | local only |

## Kafka topics

| Topic | Producer | Consumers |
|---|---|---|
| `order.created` | order-service outbox | payment-service, audit-service |
| `payment.settled` | payment-service outbox | order-service, audit-service |
| `payment.failed` | payment-service outbox | order-service, audit-service |
| `audit.dlq` | any consumer that gives up on a message | audit-service (`dead_letters` table) |

Producers use `acks=all`. Consumers commit offsets manually, only after their work is done.

## Tech

Go 1.26 · Gin · GORM + pgx · Postgres 16 · go-redis v9 · segmentio/kafka-go · Redpanda · shopspring/decimal.

## Not built yet

These were in the original plan and are not in the code: JWT auth and RBAC, rate limiting, request fingerprint middleware, the event contract registry, Prometheus/OpenTelemetry, Dockerfiles for the services, the LLM "intelligence" service (`/explain`, natural-language queries), and deployment. The guide's last section lists them as next steps.

## License

MIT
