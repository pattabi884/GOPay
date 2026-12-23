# GOPay: learn the backend patterns by reading the code

This guide walks you through GOPay one idea at a time. Each pattern gets the same five parts: the problem it solves, where it lives, one real request walked through it, how to watch it work on your machine, and a small exercise. You can read it top to bottom, or jump to a pattern. The diagrams are Mermaid, which GitHub draws for you.

## How to use this guide

Read the patterns in the order below. Each one leans on the one before it, so the order matters more than the speed.

1. **The big picture**: one payment, end to end. Read this first, even if you skip the rest.
2. **Go refresher for a Python developer**: the handful of Go habits this code uses everywhere.
3. **Layers**: how one service is split into controller, usecase and repository.
4. **Transactional outbox**: how a service changes its database and tells Kafka, without ever losing the message.
5. **Idempotent consumers**: why getting the same message twice is normal, and how every handler shrugs it off.
6. **The Razorpay saga**: signed webhooks, the inbox table, and the order the calls are made in.
7. **Double-entry ledger**: where the money lives, and why the database refuses to let it drift.
8. **Risk flags**: simple rules that score every payment.
9. **Retries and the dead-letter queue**: what happens to a message that keeps failing.
10. **Fault injection**: crashing the code on purpose, at 14 places, to prove all of the above.

Then: how to read the tests, the design choices made while finishing the project, and the exercises.

**Set up once**, from the repo root:

```bash
make up                  # 3 Postgres, Redis, Redpanda (Kafka), and the topics
make test-integration    # every test, against the real databases: all should pass
```

To watch things happen, open four terminals and run one of these in each: `make run-fake`, `make run-payment`, `make run-order`, `make run-audit`. The logs in those terminals are where you'll see each pattern work.

A tip on reading the code: open a file, find the comment that starts with the type or function name, and read that first. Most of the "why" in this repo is in those comments, and many of them are yours from July.

## The big picture: one payment, end to end

A ₹500 order goes through seven steps and three services, and every step can survive a crash. Here is the whole journey; the rest of the guide zooms into each arrow.

```mermaid
sequenceDiagram
    autonumber
    participant C as Customer (curl)
    participant O as order-service
    participant K as Kafka
    participant P as payment-service
    participant R as Razorpay (fake)
    participant A as audit-service

    C->>O: POST /orders {amount: 500}
    O->>O: one DB transaction: orders row + outbox row
    O-->>C: 201 {status: pending}
    O->>K: relay publishes order.created
    K->>P: order.created
    P->>R: POST /v1/orders (50000 paise)
    R-->>P: order_ABC
    P->>P: payments row, status processing, risk score
    K->>A: order.created (audit row)
    C->>R: customer pays (POST /dev/orders/order_ABC/pay)
    R->>P: signed webhook payment.captured
    P->>P: one DB transaction: inbox + status completed + ledger + outbox
    P->>K: relay publishes payment.settled
    K->>O: payment.settled
    O->>O: pending to confirmed
    K->>A: payment.settled (audit row)
```

In words:

1. You `POST /orders`. order-service saves the order AND an `order.created` event in one database transaction, and answers `pending`.
2. A background loop in order-service (the **relay**) copies the event to Kafka.
3. payment-service reads `order.created`, asks Razorpay to create a payment order, and saves a `processing` payment with a risk score.
4. The customer pays. Razorpay calls payment-service's webhook, signed with a secret.
5. In one transaction, payment-service records the webhook, marks the payment `completed`, writes the money movement to the ledger, and writes a `payment.settled` event.
6. Its relay copies that event to Kafka; order-service reads it and marks the order `confirmed`.
7. audit-service reads every event and keeps a copy that is never edited.

**Notice what is NOT here.** No service calls another service over HTTP and waits. They only talk through Kafka. If payment-service is down for an hour, orders still get created; they just wait in Kafka until it comes back. That property is called **loose coupling**, and it's the reason for most of the patterns that follow: once messages can wait, be retried and arrive twice, the code has to handle all of that.

**The state machines.** Each service owns one, and only ever moves forward:

```mermaid
stateDiagram-v2
    direction LR
    state "order-service" as os {
        [*] --> pending
        pending --> confirmed: payment.settled
        pending --> cancelled: payment.failed
    }
    state "payment-service" as ps {
        [*] --> processing
        processing --> completed: webhook captured
        processing --> failed: webhook failed
    }
```

**See it work.** With the four services running:

```bash
# 1. Place an order and keep its id
ORDER=$(curl -s -X POST localhost:8081/orders -H 'Content-Type: application/json' \
  -d '{"customer_id":"11111111-1111-1111-1111-111111111111","product_id":"22222222-2222-2222-2222-222222222222","amount":"500.00","currency":"INR"}')
OID=$(echo "$ORDER" | jq -r .id)

# 2. The payment it started
curl -s localhost:8082/payments/$OID | jq
RID=$(curl -s localhost:8082/payments/$OID | jq -r .razorpay_order_id)

# 3. Pay, sending the same webhook 3 times
curl -s -X POST localhost:9000/dev/orders/$RID/pay -d '{"outcome":"captured","copies":3}'

# 4. The result
curl -s localhost:8081/orders/$OID | jq .status         # "confirmed"
curl -s localhost:8082/ledger/balances | jq             # 500, -490, -10
curl -s "localhost:8083/audit/events?aggregate_id=$OID" | jq '.events[].event_type'
```

In the payment-service terminal you'll see three `razorpay webhook handled` lines for the same `event_id`: the first with `applied=true`, the other two with `applied=false`. That's the inbox pattern doing its job, and you'll meet it properly in the saga section.

## Go refresher for a Python developer

You need about ten Go habits to read this whole repo. Each one below has a Python twin, and a real line from GOPay.

**1. A package is a folder; capital letters mean public.** Every `.go` file in a folder shares one package. A name that starts with a capital letter (`NewRelay`, `Post`) can be used from other packages; a lower-case one (`publishBatch`, `markPublished`) can't. Python's version is the leading underscore, except Go enforces it. A folder named `internal/` goes further: only code inside the parent folder may import it, so nothing outside `payment-service/` can reach `payment-service/internal/...`.

**2. Structs and methods instead of classes.** There's no `class` and no inheritance. You declare data with `struct` and attach functions to it:

```go
type Relay struct { db *gorm.DB; batchSize int }        // pkg/outbox/relay.go
func (r *Relay) Run(ctx context.Context) { ... }        // r is Python's self
```

`*Relay` means "pointer to a Relay": the method can change the struct, and it isn't copied on each call. Constructors are just functions by convention, named `NewSomething` (`NewRelay`, `NewGormPaymentRepository`), playing the role of `__init__`.

**3. Interfaces are satisfied silently.** This is the big one. In `payment-service/internal/usecase/create_payment_from_order.go`:

```go
type PaymentRepository interface {
    CreateProcessingIfNotExists(ctx context.Context, payment entity.Payment) (bool, error)
    ExistsForOrder(ctx context.Context, orderID uuid.UUID) (bool, error)
    RiskProfile(ctx context.Context, customerID uuid.UUID, now time.Time) (risk.Profile, error)
}
```

`GormPaymentRepository` never says "I implement PaymentRepository". It just has those three methods, so it fits. That's duck typing checked by the compiler, the same idea as Python's `typing.Protocol`. The Go habit is to declare the interface **where it's used** (in the usecase), listing only the methods that user needs. That's why the tests can pass a tiny hand-written fake (`fakeRepo` in `create_payment_from_order_test.go`) with no mocking library.

**4. Errors are return values, not exceptions.** Functions return `(result, error)` and the caller checks it right away:

```go
created, err := u.paymentRepo.CreateProcessingIfNotExists(ctx, payment)
if err != nil {
    return CreatePaymentFromOrderResult{}, fmt.Errorf("create payment from order: %w", err)
}
```

`%w` wraps the error, adding context while keeping the original inside, like `raise NewError(...) from err`. Later, `errors.Is(err, apperrors.ErrConflict)` digs through the wrapping to ask "is ErrConflict in there somewhere?", which is how `order_controller.go` turns errors into HTTP status codes. The sentinel errors live in `pkg/apperrors/errors.go`; think of them as your own exception classes.

**5. `defer` is `finally`.** `defer sqlDB.Close()` runs when the function returns, however it returns. You'll see it right after anything that must be closed, the same job as a `with` block.

**6. `context.Context` carries "stop now" through the program.** Almost every function takes `ctx` first. In `cmd/main.go`, `signal.NotifyContext` makes a context that is cancelled when you press Ctrl-C. Every loop checks it:

```go
select {
case <-ctx.Done():   // someone asked us to stop
    return
case <-ticker.C:     // or the next tick arrived
}
```

The nearest Python idea is an `asyncio` task being cancelled, except Go passes the signal explicitly as an argument. Database calls and HTTP calls take `ctx` too, so a shutdown also stops a query that is still running.

**7. Goroutines and WaitGroups instead of threads.** `go relay.Run(ctx)` starts the relay running in the background, like `threading.Thread(target=...).start()` but very cheap: GOPay runs a handful of them per service. `sync.WaitGroup` counts them so `main` can wait for all of them to finish before exiting (`wg.Add(1)`, `defer wg.Done()`, `wg.Wait()`), like `thread.join()` for a group.

**8. Closures as decorators.** `VerifyRazorpay(secret)` in `payment-service/internal/middleware/verify_razorpay.go` returns a function that remembers `secret`. That's a Python decorator factory: `def verify_razorpay(secret): def middleware(request): ...; return middleware`. Gin runs the handlers for a route left to right, and `c.Next()` passes control to the next one, like calling the wrapped function inside a decorator.

**9. Struct tags are field metadata.** `` OrderID uuid.UUID `json:"order_id"` `` tells the JSON encoder the field's name on the wire, like `Field(alias="order_id")` in Pydantic. `` `gorm:"type:uuid;primaryKey"` `` does the same for the database.

**10. Zero values and pointers for "maybe nothing".** A Go `string` can't be `None`; its empty value is `""`. When the database needs a real NULL, the code uses a pointer: `RazorpayOrderID *string` in `gorm_payment_repository.go` is either `nil` (NULL) or points at a string, which is Python's `Optional[str]`. Your own comment in `toPaymentModel` explains why that matters for old rows.

Two smaller ones: `:=` declares and assigns in one go (`x := 5`), and money is never a float here: `shopspring/decimal` is Go's version of Python's `Decimal`.

## Pattern 1: layers in each service

Every service is cut into the same four layers, and each layer only talks to the one below it. This keeps HTTP details out of the business rules and SQL out of both.

```mermaid
flowchart LR
    H[HTTP or Kafka message] --> C[controller / consumer<br/>parse input, map errors]
    C --> U[usecase<br/>business rules]
    U --> I((interface))
    I -.implemented by.-> R[repository<br/>SQL via GORM]
    I -.implemented by.-> G[gateway<br/>Razorpay HTTP]
    R --> DB[(Postgres)]
    G --> RZ[Razorpay]
```

**The problem it solves.** If the HTTP handler wrote SQL directly, you couldn't test the rule "a payment must have a positive amount" without starting a web server and a database. With layers, the rule lives in a usecase you can call with fakes.

**Where it lives** (payment-service as the example):

| Layer | Folder | Example |
|---|---|---|
| Entry point | `cmd/main.go` | builds every object and wires them together |
| Controller / consumer | `internal/controller`, `internal/consumer` | `webhook_controller.go`, `order_created_consumer.go` |
| Usecase | `internal/usecase` | `create_payment_from_order.go` |
| Entity | `internal/entity` | `payment.go`: plain structs, no database tags |
| Repository | `internal/repository` | `gorm_payment_repository.go` |
| Gateway (port + adapter) | `internal/gateway` | `gateway.go` (the interface), `razorpay.go` (the real one) |

**Walk one request through it.** An `order.created` message arrives:

1. `consumer/order_created_consumer.go` `Handle` decodes the JSON into `OrderCreatedPayload`. It knows about Kafka; nothing below it does.
2. It calls `usecase.CreatePaymentFromOrderUsecase.Execute` with plain values. The usecase validates, asks the repository for a risk profile, calls the gateway, then asks the repository to save.
3. The usecase only knows `PaymentRepository` and `gateway.Gateway`, two interfaces. It has no idea Postgres or Razorpay exist.
4. `main.go` is the one place that knows which real types fill those interfaces: `repository.NewGormPaymentRepository(db, ...)` and `gateway.NewRazorpayClient(...)`. This is **dependency injection** done by hand, and it reads top to bottom: repo, then usecases, then controllers, then router.

**Ports and adapters.** `gateway.Gateway` is a "port" (a socket shaped like "something that can create a payment order"). `RazorpayClient` is one "adapter" that fits it. The tests plug in `fakeGateway`. You could add Stripe as a second adapter without touching the usecase.

**See it.** Run `go test ./payment-service/internal/usecase/ -v`. Those tests run the real business rules with no database, no Kafka and no network, in a few milliseconds. That speed is the payoff of layering.

**Exercise.** In `order-service`, follow `GET /orders/:id` from `server.go` to `controller/order_controller.go` (`Get`) to `usecase/get_order.go` to `repository/gorm_order_repository.go` (`FindByID`). Then write a test for `GetOrderUsecase` with a fake repository that returns `apperrors.ErrNotFound`, and check the controller would answer 404.

## Pattern 2: transactional outbox, cursor relay and laggard sweep

The outbox makes "save to the database" and "tell Kafka" behave like one action, so an event is never lost and never invented.

**The problem.** order-service must do two things: insert the order, and publish `order.created`. They are two different systems, so there is no single "commit" for both. Whichever you do first, a crash between them breaks something:

| Order of steps | Crash in between leaves | Result |
|---|---|---|
| DB insert, then Kafka publish | an order nobody is told about | the customer is never charged; the order sits in `pending` forever |
| Kafka publish, then DB insert | an event about an order that doesn't exist | payment-service charges for a ghost order |

**The fix.** Don't publish from the request at all. Write the event into an `outbox_events` table **in the same database transaction** as the order. Postgres guarantees both rows commit together or neither does. A separate background loop, the relay, reads committed outbox rows and publishes them.

```mermaid
flowchart LR
    subgraph tx[one DB transaction]
      A[INSERT orders] --> B[INSERT outbox_events<br/>published = false]
    end
    tx --> C[(order DB)]
    C -->|relay polls every 500 ms| D[relay]
    D -->|1. publish, acks=all| K[(Kafka)]
    D -->|2. UPDATE published = true| C
    D -->|3. SET cursor = id| R[(Redis)]
```

**Where it lives.**

- The transaction: `order-service/internal/repository/gorm_order_repository.go`, `Create`. Look for `r.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error { ... })`. Returning an error from that function rolls everything back; returning `nil` commits.
- The relay: `pkg/outbox/relay.go`. Both services use the same code, each with its own `ServiceName`.
- The table: `order-service/migrations/0000001_create_orders_table.up.sql`. Note the partial index `WHERE published = FALSE`: it only contains rows the relay still has to send, so it stays tiny.

**Walk one event through the relay** (`publishBatch`):

1. `loadCursor` reads `outbox:cursor:order-service` from Redis, say `41`.
2. It queries `WHERE id > 41 AND published = false ORDER BY id LIMIT 100`. Thanks to the cursor this is a quick index lookup, not a scan of every row ever written.
3. For each row, in order: publish to Kafka (and wait for Kafka to say it's stored), mark the row published, move the cursor to its id.

**The laggard sweep: your bug fix from July, now with a test.** Ids come from a Postgres sequence when a row is *inserted*, but transactions *commit* in any order. So this can happen:

```mermaid
sequenceDiagram
    participant A as request A
    participant B as request B
    participant DB as Postgres
    participant R as relay
    A->>DB: BEGIN, insert outbox row, gets id 100
    B->>DB: BEGIN, insert outbox row, gets id 101
    B->>DB: COMMIT
    R->>DB: id > cursor: sees only 101 (100 isn't committed)
    R->>R: publish 101, cursor = 101
    A->>DB: COMMIT (row 100 is now visible)
    R->>DB: id > 101: row 100 is never seen again
    Note over R: STRANDED, until...
    R->>DB: sweep: published = false AND created_at older than 10s
    R->>R: publish 100
```

So the cursor is only a speed-up; `published = false` is the truth. Every 60 polls, `publishSweep` ignores the cursor and picks up any unpublished row older than 10 seconds. The 10 second grace keeps it from racing transactions that are still open.

**See it.** `TestLaggardSweepRescuesEventStrandedByOutOfOrderCommit` in `pkg/outbox/relay_integration_test.go` replays exactly the diagram above: it holds transaction A open, commits B, runs the relay, commits A, shows the row is stranded, then runs the sweep and shows it's rescued. Run it alone:

```bash
make up
GOPAY_TEST_POSTGRES_DSN='postgres://gopay:gopay@127.0.0.1:55432/postgres?sslmode=disable' \
GOPAY_TEST_REDIS_ADDR=127.0.0.1:6379 \
go test ./pkg/outbox/ -run Laggard -v
```

With the services running, you can also watch the outbox table fill and drain:

```bash
docker exec -it gopay-postgres-order psql -U gopay -d gopay_order \
  -c "SELECT id, event_type, published, created_at FROM outbox_events ORDER BY id DESC LIMIT 5;"
docker exec -it gopay-redis redis-cli GET outbox:cursor:order-service
```

**A consequence to keep in mind.** The relay can publish the same row twice: if it crashes after Kafka accepted the message but before `markPublished`, the row is still `false` on restart. The outbox gives you **at-least-once** delivery, never exactly-once. The next pattern is how every consumer copes with that.

**Exercise.** Add `SweepEvery: 5` and `SweepGrace: time.Second` to the `outbox.RelayConfig` in `order-service/cmd/main.go` and watch the log for `outbox relay swept laggard events` (it only appears when there's a laggard, so it should stay quiet). Then explain to yourself why a grace of 0 would be dangerous in production: what could the sweep publish that the cursor path is about to publish too?

## Pattern 3: idempotent consumers

Every message in GOPay can arrive more than once, so every handler is written so that the second, third or tenth copy changes nothing. "Idempotent" just means "doing it twice has the same effect as doing it once".

**The problem.** Duplicates are not rare accidents; they're built into the system. Three sources:

1. The relay publishes again after a crash (previous pattern).
2. A consumer finishes its work, then crashes before telling Kafka "done" (committing the offset). Kafka hands the message to the restarted consumer again.
3. Razorpay resends a webhook whenever it doesn't get a 200 back quickly.

**The fix.** Make the database refuse the duplicate effect. GOPay uses three tools for this, all visible in the repositories:

| Tool | How it works | Where |
|---|---|---|
| `INSERT ... ON CONFLICT DO NOTHING` on a unique key | the second insert silently does nothing; `RowsAffected == 0` tells you it was a duplicate | payments (`order_id`), audit events (`event_type, event_id`), webhook inbox (`event_id`), ledger (`idempotency_key`) |
| Compare-and-set update | `UPDATE ... WHERE id = ? AND status = 'pending'`: only one caller can ever match | `MarkConfirmed`, `MarkCancelled`, the webhook status flip |
| Check before an expensive call | skip work you can see is done | `ExistsForOrder` before calling Razorpay |

**Walk one duplicate through.** Look at `MarkConfirmed` in `order-service/internal/repository/gorm_order_repository.go`:

1. It runs `UPDATE orders SET status='confirmed', version = version + 1 WHERE id = ? AND status = 'pending'`.
2. First delivery: one row matches, `RowsAffected == 1`, return `(true, nil)`.
3. Second delivery: the status is already `confirmed`, so zero rows match.
4. Instead of guessing, it **diagnoses**: it reads the current status. If it's already `confirmed`, the duplicate is harmless: return `(false, nil)` and the consumer commits the offset. If it's `cancelled`, two events contradict each other: return `ErrConflict`, which sends the message to the dead-letter queue for a person to look at.

That diagnose step is the difference between "silently ignore anything odd" and "ignore only what's provably a duplicate".

**Why commit the offset AFTER the work.** In `pkg/kafkax/consumer.go`, the loop is fetch, handle, then `CommitMessages`. If it committed first and then crashed, the message would be lost (at-most-once). Committing last means a crash causes a redelivery instead (at-least-once), and idempotent handlers turn that into exactly-once *effects*. `CommitInterval: 0` in `NewReader` turns off kafka-go's automatic commits, so nothing is committed behind your back.

**See it.**

- `go test ./order-service/internal/repository/ -run Concurrent -v` (with the test env vars from the outbox section): 50 goroutines confirm the same order at the same instant; exactly one wins, 49 get `(false, nil)`, and `version` ends at 2.
- In the demo from the big picture, `copies:3` sends one webhook three times. The payment-service log shows `applied=true` once and `applied=false` twice.

**Exercise.** Find the one write in the codebase that is NOT protected by a unique key or a compare-and-set. (Hint: look at what happens to Razorpay when `order.created` is processed twice at exactly the same moment, and read the comment above `ExistsForOrder` in `create_payment_from_order.go`.) Is that acceptable? Why?

## Pattern 4: the Razorpay saga, signed webhooks and the inbox

A saga is a business process spread over several services, held together by events instead of one big database transaction. GOPay's saga is "order placed, then paid, then confirmed", and its riskiest step is the call out to Razorpay.

**The problem.** No database transaction can include Razorpay. So the order of calls, and what each crash leaves behind, has to be designed on purpose.

**Choreography, not orchestration.** No service is in charge. Each one reacts to an event and emits the next one:

```mermaid
flowchart LR
    O1[order-service<br/>creates order] -->|order.created| P1[payment-service<br/>creates Razorpay order]
    P1 -.waits for customer.-> W[Razorpay webhook]
    W --> P2[payment-service<br/>completed or failed]
    P2 -->|payment.settled| O2[order-service<br/>confirmed]
    P2 -->|payment.failed| O3[order-service<br/>cancelled]
```

A failed payment is the saga's **compensating step**: the order isn't left hanging, it's moved to `cancelled`.

**Step 1: Razorpay first, database second.** Read the long comment you wrote in `payment-service/internal/usecase/create_payment_from_order.go`. The usecase calls `gateway.CreateOrder` and only then inserts the `processing` payment. If it crashes in between, Razorpay holds an "orphan" order whose id nobody ever received, so nobody can pay it: harmless. The opposite order would leave a `processing` row with no Razorpay id, which a redelivery could never repair (the insert is skipped `ON CONFLICT`). The chaos harness crashes exactly there (`payment.after_gateway_order_before_insert`) and the matrix shows one orphan and a correct outcome.

**Step 2: the webhook, checked by HMAC.** Anyone on the internet can POST to `/webhooks/razorpay`, so the first handler on that route is `VerifyRazorpay` (`internal/middleware/verify_razorpay.go`):

1. Read the raw body bytes.
2. Compute `HMAC-SHA256(body, webhook_secret)` as hex. Only Razorpay and we know the secret.
3. Compare with the `X-Razorpay-Signature` header using `hmac.Equal`, which takes the same time whether the first byte or the last differs, so an attacker can't guess the signature byte by byte from response times.
4. Mismatch: 401 and stop. Match: put the body back (`io.NopCloser(bytes.NewBuffer(body))`, because reading it emptied it) and call `c.Next()`.

It must be the raw bytes: `{"a":1}` and `{"a": 1}` mean the same JSON but have different signatures.

**Step 3: one transaction for everything the webhook changes.** `applyWebhookOutcome` in `internal/repository/gorm_payment_repository.go` does four things inside one database transaction:

```mermaid
flowchart TB
    S[webhook verified] --> I{1. INSERT webhook_events<br/>event_id UNIQUE}
    I -->|duplicate| N[nothing else happens<br/>commit, answer 200]
    I -->|new| F{2. UPDATE payments<br/>WHERE status = processing}
    F -->|0 rows, already in that state| N
    F -->|0 rows, contradicting state| X[ErrConflict<br/>roll back ALL, answer 500]
    F -->|1 row| L[3. ledger.Post settle:payment_id<br/>captured only]
    L --> B[4. INSERT outbox payment.settled]
    B --> C[COMMIT, answer 200]
```

- Step 1 is the **inbox pattern**: the mirror image of the outbox. The outbox makes sure we *send* each event; the inbox makes sure we *act on* each received event once.
- On a contradiction (captured, then failed), even the inbox row rolls back, so Razorpay keeps retrying and the 500s are loud in the logs. Your comment calls this "needs eyes".
- A webhook for an order we never stored (an orphan) is acknowledged and recorded, but changes nothing.

**See it.**

```bash
# A forged webhook: 401
curl -i -X POST localhost:8082/webhooks/razorpay -H 'X-Razorpay-Signature: deadbeef' \
  -H 'X-Razorpay-Event-Id: evt_x' --data-binary '{"event":"payment.captured"}'

# A correctly signed one, made the way Razorpay makes it
BODY='{"event":"payment.captured","payload":{"payment":{"entity":{"id":"pay_1","order_id":"order_none"}}}}'
SIG=$(printf '%s' "$BODY" | openssl dgst -sha256 -hmac "dev_webhook_secret" -r | cut -d' ' -f1)
curl -i -X POST localhost:8082/webhooks/razorpay -H "X-Razorpay-Signature: $SIG" \
  -H 'X-Razorpay-Event-Id: evt_demo_1' --data-binary "$BODY"     # 200, applied=false (unknown order)
```

Tests to read: `verify_razorpay_test.go` (the signature is checked against one computed with `openssl`), and in `gorm_payment_repository_integration_test.go`: `TestWebhookReplayIsProcessedOnce`, `TestConcurrentWebhooksSettleExactlyOnce` (50 different event ids at once, one settlement), `TestContradictoryWebhookIsAConflictAndRollsBack`.

**About the fake Razorpay.** `tools/fakerazorpay` copies the parts of Razorpay this code touches: `POST /v1/orders` (amount in paise, basic auth) and signed webhooks that retry until they get a 2xx. It never talks to the real Razorpay. To try the real one, use Razorpay's test mode: set `RAZORPAY_BASE_URL=https://api.razorpay.com` and test keys.

**Exercise.** Razorpay also sends an `order.paid` event. `HandleRazorpayWebhookUsecase` acknowledges and ignores it. Write down what could go wrong if it handled both `payment.captured` and `order.paid` as "settle", and which line of `applyWebhookOutcome` would save you.

## Pattern 5: the double-entry ledger

GOPay never stores a balance. It stores every movement of money as a few rows that add up to zero, and a balance is just the sum of an account's rows. That one rule makes drift impossible and double-settling a database error.

**The problem.** The obvious design is a `balance` column you read, change and write back. It needs a lock so two settlements don't overwrite each other, and when a crash lands between two updates (merchant credited, fee not taken), the numbers disagree and someone has to write a reconciler to repair them. The ledger removes the reason a reconciler is needed.

**The idea, with GOPay's real numbers.** A ₹500 payment settles with a 2% fee. That's one ledger **transaction** with three **legs**. A positive amount is a debit, a negative one a credit:

| Account | Amount | Meaning |
|---|---|---|
| `gateway:razorpay:receivable` | +500.00 | Razorpay collected ₹500 and owes it to us |
| `merchant:payable` | -490.00 | we owe the merchant their sale minus our fee |
| `platform:fees` | -10.00 | our revenue |
| **sum** | **0.00** | money moved; none appeared or vanished |

The merchant's balance is `SELECT SUM(amount) FROM ledger_entries WHERE account = 'merchant:payable'`. There's no second copy of that number that could disagree.

```mermaid
flowchart LR
    W[webhook: payment.captured] --> T[ledger transaction<br/>key settle:payment_id]
    T --> L1[+500.00 gateway:razorpay:receivable]
    T --> L2[-490.00 merchant:payable]
    T --> L3[-10.00 platform:fees]
    L1 & L2 & L3 --> Z{sum = 0?<br/>checked at COMMIT}
```

**Three layers of protection**, from weakest to strongest:

1. **Go checks first.** `ledger.Validate` in `pkg/ledger/ledger.go` refuses fewer than 2 legs, mixed currencies, zero legs, more than 2 decimals, or a sum that isn't zero.
2. **The database checks again at COMMIT.** `payment-service/migrations/0000005_create_ledger.up.sql` adds a `CONSTRAINT TRIGGER ... DEFERRABLE INITIALLY DEFERRED`. "Deferred" means it runs when the transaction commits, after all legs are in, so legs can be inserted one by one. Even a hand-written `INSERT` in psql can't leave the books unbalanced. Two more triggers make both tables **append-only**: `UPDATE` and `DELETE` are refused. A mistake is fixed by posting a reversing transaction, the way accountants always have.
3. **Each business event can post once.** `idempotency_key` is `UNIQUE`. Settling payment X always uses `settle:<X's id>`, so a second attempt hits `ON CONFLICT DO NOTHING` and `Post` returns `posted = false`. Double-settling isn't caught by a check; the database simply has no room for it.

**Where it lives.**

- `pkg/ledger/ledger.go`: `Post`, `Balance`, `Balances`, `Verify`. Generic: it knows nothing about payments.
- `payment-service/internal/accounting/settlement.go`: the chart of accounts and `SettlementPostings`, which decide WHICH legs a settlement produces. The merchant leg is `amount - fee`, not `amount * 0.98`, so rounding can never leave the legs a paisa away from zero.
- The call site: `SettleFromWebhook` in `gorm_payment_repository.go` passes the open transaction `tx` into `ledger.Post`, so the posting commits together with the status flip and the outbox row. GORM turns the inner `Transaction` into a `SAVEPOINT`.
- `GET /ledger/verify` runs three checks over the whole ledger: every transaction sums to zero (I1), has at least two legs (I2), and all legs of each currency sum to zero (I3). It should always say `{"ok":true,"violations":[]}`; it exists so you can prove that rather than hope it.

**See it.**

```bash
curl -s localhost:8082/ledger/balances | jq
curl -s localhost:8082/ledger/verify | jq

# Try to cheat, by hand, in psql:
docker exec -it gopay-postgres-payment psql -U gopay -d gopay_payment
gopay_payment=# UPDATE ledger_entries SET amount = amount * 2;
ERROR:  the ledger is append-only: UPDATE on ledger_entries is not allowed
```

The property test, `TestPropertyConcurrentRandomPostingsKeepBooksBalanced` in `pkg/ledger/ledger_integration_test.go`, makes 300 random balanced transactions, delivers each one 1 to 4 times from 40 goroutines in random order, then checks that each posted exactly once, `Verify` is clean, and every balance equals an independent sum computed in Go. It uses a fixed random seed (42), so if it ever fails, it fails the same way every time.

**Design choice made while finishing.** Your July plan had a four-leg settlement (the fee as a separate pair of legs). I used three legs with the fee taken from the merchant's share, which nets to the same balances and reads more simply. There's one merchant account, because orders don't carry a merchant id yet.

**Exercise.** Add refunds. A refund of payment X is the settlement in reverse, under the key `refund:<X's id>`. Write `RefundPostings` in `accounting/settlement.go`, then a test that settles, refunds, and refunds again, and checks: every balance is back to 0, `Verify` is clean, and the second refund posted nothing. Then decide: should the fee be refunded too?

## Pattern 6: rule-based risk flags

Each new payment is scored by four plain rules against the customer's history. A flag is recorded and explained, but it never blocks the payment.

**The problem.** You want to notice suspicious payments (a burst of them, an amount far above normal), but any score on the money path must be explainable and testable. That ruled out the embedding idea from your original plan: you couldn't say why a payment scored 0.82, or test it.

**The rules** (`payment-service/internal/risk/risk.go`):

| Rule | Fires when | Points |
|---|---|---|
| `VELOCITY` | 3 or more earlier payments by this customer in the last 10 minutes | 40 |
| `NEW_CUSTOMER_HIGH_AMOUNT` | first ever payment is ₹10,000 or more | 30 |
| `AMOUNT_SPIKE` | at least 3 earlier payments, and this amount is 3 standard deviations above their average (or over 3x the average when they were all the same) | 30 |
| `ODD_HOURS_HIGH_VALUE` | between midnight and 5 AM IST, ₹5,000 or more | 20 |

A score of 50 or more sets `flagged = true`. One rule alone never flags; two together do.

**How it flows.**

1. `CreatePaymentFromOrderUsecase.Execute` asks the repository for a `risk.Profile`: one SQL query (`RiskProfile` in `gorm_payment_repository.go`) that counts earlier payments, counts recent ones with `COUNT(*) FILTER (WHERE created_at >= ...)`, and computes `AVG` and `STDDEV_POP` of the amounts. The index added in migration 0006 on `(customer_id, created_at)` keeps it fast.
2. `risk.Assess(profile, amount, now)` is a **pure function**: no database, no clock of its own, same inputs give the same answer. That's why `risk_test.go` can be a simple table of cases.
3. The result is stored on the payment (`risk_score`, `risk_flagged`, `risk_reasons` as JSON) and logged.

**Mechanism versus policy.** The scorer only flags. What to do with a flag (block, send to manual review, ask for 3-D Secure) is a business decision, so it's kept out of this code. Changing the policy later doesn't touch the scoring, and the other way round.

**Testing with time.** The usecase holds `now func() time.Time`. Production uses the real clock; `TestRiskIsAssessedAndStored` replaces it with a fixed time. In Python you'd reach for `freezegun` or patching `datetime`; in Go you pass the clock in.

**See it.** Send four orders quickly for the same customer, then look at the fourth payment:

```bash
for i in 1 2 3 4; do
  curl -s -X POST localhost:8081/orders -H 'Content-Type: application/json' \
    -d '{"customer_id":"33333333-3333-3333-3333-333333333333","product_id":"22222222-2222-2222-2222-222222222222","amount":"500.00","currency":"INR"}' | jq -r .id
done
curl -s localhost:8082/payments/<the 4th order id> | jq .risk
```

You'll see `VELOCITY` with 40 points, but `flagged: false`, because one rule isn't enough. Make the fourth one ₹5,000 and you get `AMOUNT_SPIKE` too, and the flag.

**Exercise.** Emit a `payment.risk_flagged.v1` event through the outbox (same transaction as the payment insert) whenever a payment is flagged, and have audit-service record it. You'll touch the repository, `eventTopic` in the Kafka publisher, a new topic in the Makefile, and a fourth audit consumer.

## Pattern 7: retries and the dead-letter queue

A message that fails is retried with growing waits; one that keeps failing, or can never succeed, is parked on a dead-letter topic so the messages behind it can keep moving.

**The problem.** Kafka delivers a partition's messages strictly in order. Before this work, every consumer did `continue` without committing when a handler failed, so the same broken message was fetched again forever, and every message behind it on that partition waited forever too. That's a **poison message**, and it was the first finding in your July code review.

**The loop** (`pkg/kafkax/consumer.go`), shared by all seven consumers in the repo:

```mermaid
flowchart TB
    F[FetchMessage] --> H[handler]
    H -->|ok| P[fault point] --> CM[CommitMessages] --> F
    H -->|error| Q{permanent?<br/>bad JSON, invalid input,<br/>not found, conflict}
    Q -->|yes| D[write to audit.dlq]
    Q -->|no| R{retries left?<br/>3, waiting 1s, 2s, 4s}
    R -->|yes| W[wait] --> H
    R -->|no| D
    D -->|written| CM
    D -->|DLQ down| D
```

Three details matter:

1. **Transient or permanent.** A database timeout may work in a second, so it's retried. Bad JSON never will, so it goes straight to the DLQ. Handlers mark these with `kafkax.Permanent(err)`; anything wrapping `apperrors.ErrInvalidInput` counts as permanent too. order-service also treats "order not found" and "order in the wrong state" as permanent (`permanentIfBusinessError`).
2. **Never commit before the dead letter is written.** If the DLQ write fails, the loop keeps trying it. Committing first would lose the message for good. `TestOffsetNotCommittedUntilDLQWriteSucceeds` checks this.
3. **The dead letter keeps everything** needed to investigate or replay: which consumer, the original topic, partition and offset, the reason, the error, the attempt count and the payload.

audit-service reads `audit.dlq` and stores each letter in its `dead_letters` table, once per DLQ position. If even that fails, it parks the letter on `audit.dlq.parked`, so a dead letter can never loop back onto its own topic.

**One Go detail.** The loop takes interfaces (`Reader`, `Writer`) holding just the methods it calls on kafka-go's types. Production passes the real `*kafka.Reader`; the tests pass `fakeReader` and `fakeWriter`. Same trick as the usecases.

**See it.** Put a broken message straight onto `order.created`:

```bash
echo 'this is not json' | docker exec -i gopay-redpanda rpk topic produce order.created -k bad-key
curl -s localhost:8083/audit/dead-letters | jq -c '.dead_letters[] | {consumer, reason, error}'
```

Two consumers read `order.created`, and both give up at once, without retrying, because nothing about bad input gets better with time. payment-service logs `message can never succeed, dead-lettering` with `consumer=payment.order_created` (the JSON doesn't parse), and audit-service logs the same with `consumer=audit.order_created` (the message has no `event_id` header). Both letters show up in `/audit/dead-letters` with reason `INVALID_PAYLOAD`. The next real order still flows straight through.

**Exercise.** Write a small `tools/replay` command that reads one row from `dead_letters` by id and publishes its payload back to `original_topic`. Then think about it: when is replaying safe? (Hint: the consumers are idempotent, so replaying something that already succeeded is harmless. Why?)

## Pattern 8: fault injection and the convergence matrix

Every pattern above claims to survive a crash. The harness makes each claim into an experiment: it kills a service at a named line, restarts it, and checks the money and the orders still end up exactly right. All 14 crashes recover.

**The mechanism** is tiny. `pkg/faultpoint/faultpoint.go`:

```go
func Hit(name string) {
    if os.Getenv("FAULT_POINT") != name { return }   // normal runs: a string compare, nothing else
    os.Exit(137)                                     // the same exit code as kill -9
}
```

`os.Exit` doesn't run deferred functions, doesn't close connections nicely and doesn't commit anything, so it behaves like a real crash, an out-of-memory kill or a pulled plug. The names are constants in `pkg/faultpoint/points.go`, so a typo is a compile error. The calls sit in the gaps you'd worry about:

| Fault point | The gap |
|---|---|
| `order.create.after_order_insert_before_outbox` | inside the order transaction, between its two inserts |
| `relay.after_publish_before_mark` | Kafka has the event, the outbox row says unpublished |
| `relay.after_mark_before_cursor` | row marked published, Redis cursor not moved |
| `consumer.<name>.after_handle_before_commit` | work done, Kafka not told |
| `payment.after_gateway_order_before_insert` | Razorpay order exists, our payment row doesn't |
| `webhook.after_inbox_before_flip` | inside the webhook transaction, after the inbox insert |
| `webhook.after_ledger_before_outbox` | inside the webhook transaction, after the ledger post |
| `webhook.after_commit_before_respond` | committed, but Razorpay never hears 200 |

**The harness** (`tools/chaos`) acts like a tiny Kubernetes. For each scenario in `scenarios.go`:

```mermaid
sequenceDiagram
    participant H as harness
    participant S as target service
    participant Sys as the other services
    H->>S: restart with FAULT_POINT=webhook.after_commit_before_respond
    H->>Sys: POST /orders, wait for payment, fake customer pays
    S-->>S: reaches the line, os.Exit(137)
    H->>S: restart without FAULT_POINT
    loop every 500 ms, up to 90 s
      H->>Sys: run all convergence checks
    end
    H->>H: record crashed, converged, time
```

The checks, for each scenario's order: exactly one order; the right final status for the order and the payment; exactly one event of each kind in each outbox; exactly one ledger settlement (none for a failed payment); `/ledger/verify` clean; each event in the audit trail exactly once; and the expected number of Razorpay orders (one orphan only for the gateway crash).

**The result**, from the run on this branch (full table and the "what it leaves behind" notes in `docs/CONVERGENCE.md`):

| Scenario | Crashed service | Converged | Time |
|---|---|---|---|
| baseline (no crash) | none | yes | 1.1 s |
| order-tx | order-service | yes | 10.3 s |
| order-relay-publish | order-service | yes | 10.3 s |
| order-relay-cursor | order-service | yes | 10.3 s |
| pay-consume | payment-service | yes | 0.8 s |
| pay-gateway | payment-service | yes | 10.5 s |
| webhook-inbox | payment-service | yes | 1.6 s |
| webhook-ledger | payment-service | yes | 1.3 s |
| webhook-respond | payment-service | yes | 0.8 s |
| pay-relay-publish | payment-service | yes | 1.4 s |
| pay-relay-cursor | payment-service | yes | 0.8 s |
| order-consume-settled | order-service | yes | 6.6 s |
| order-consume-failed | order-service | yes | 1.1 s |
| webhook-inbox-failed | payment-service | yes | 6.2 s |
| audit-consume | audit-service | yes | 1.4 s |

**Reading the times.** Rows near 10 seconds are a restarted Kafka consumer waiting for its group to rebalance: a consumer that dies without saying goodbye keeps its partitions until its 10 second session timeout passes (`SessionTimeout` in `kafkax.NewReader`). Nothing is lost while it waits.

**It found a real problem.** On its first run, `order-relay-publish` failed one check: two Razorpay orders for one order. A duplicate `order.created` made payment-service call Razorpay a second time before its `ON CONFLICT` insert quietly discarded the result. The money was still right, but every redelivery made a useless orphan. The fix is the `ExistsForOrder` check before the gateway call. The unique key still settles any true race; the check just stops the common case. That's the point of the harness: it turns "should be fine" into something you can see.

**See it.**

```bash
make up
make chaos                                   # every scenario, about 3 minutes
go run ./tools/chaos -only webhook-respond   # one scenario
tail -f /tmp/gopay-chaos/payment-service.log # look for FAULTPOINT HIT
```

**Exercise.** `publishSweep` also calls `faultpoint.Hit(RelayAfterPublishBeforeMark)`, but no scenario ever reaches the sweep, because nothing strands a row during a normal run. Give the sweep its own point name and write a scenario that strands a row on purpose (the outbox integration test shows how), then crashes in the sweep. What should the checks expect afterwards?

## Tests: what they prove and how to run them

There are 53 tests (78 counting sub-cases) in 14 packages, and all of them pass, including with Go's race detector on. They come in two kinds.

**Unit tests** need nothing but Go and run in milliseconds: `make test`. They cover the business rules with hand-written fakes: order and payment validation, the risk rules, the settlement legs, HMAC verification, the Razorpay client against a local HTTP server, the consumer loop's retry and dead-letter behaviour, and the fault point itself.

**Integration tests** run against real Postgres and Redis: `make up`, then `make test-integration`. Each test gets a brand-new database with the service's migrations applied, and drops it at the end (`pkg/testutil`), so tests never see each other's rows. Without the environment variables they skip themselves, which is why `make test` works without Docker.

The ones worth reading first, because each proves one pattern:

| Test | File | Proves |
|---|---|---|
| `TestLaggardSweepRescuesEventStrandedByOutOfOrderCommit` | `pkg/outbox/relay_integration_test.go` | the out-of-order commit bug, and the sweep that fixes it |
| `TestCreateRollsBackOrderWhenOutboxInsertFails` | `order-service/internal/repository/..._integration_test.go` | the order and its event commit together or not at all |
| `TestConcurrentConfirmFlipsOnce` | same file | 50 duplicate deliveries at once, one state change |
| `TestWebhookReplayIsProcessedOnce` | `payment-service/internal/repository/..._integration_test.go` | the inbox: 5 deliveries, 1 settlement, 1 event |
| `TestConcurrentWebhooksSettleExactlyOnce` | same file | 50 webhooks at once, 1 ledger transaction |
| `TestDatabaseRejectsUnbalancedTransaction` | `pkg/ledger/ledger_integration_test.go` | the deferred trigger refuses a raw SQL insert that doesn't balance |
| `TestPropertyConcurrentRandomPostingsKeepBooksBalanced` | same file | random concurrent postings with retries keep the books exact |
| `TestPoisonMessageGoesToDLQAndPartitionMovesOn` | `pkg/kafkax/consumer_test.go` | a message that always fails no longer blocks its partition |
| `TestSignMatchesOpenSSL` | `payment-service/internal/middleware/verify_razorpay_test.go` | our HMAC matches the one `openssl` computes |

**Go testing habits you'll see.** Test files end in `_test.go` and live next to the code. A test is `func TestXxx(t *testing.T)`; `t.Fatalf` fails it (like `assert` in pytest, plus a message). Table-driven tests (a slice of cases looped with `t.Run(name, ...)`) are Go's version of `@pytest.mark.parametrize`. `t.Cleanup` is a fixture's teardown. `t.Helper()` makes a failure point at the caller's line instead of the helper's.

Run one test: `go test ./pkg/ledger/ -run Property -v`. Add `-race` to any test command to have Go watch for data races between goroutines.

## Design choices made while finishing, and what isn't built

Where the repo left a choice open, I picked a default and wrote it down here, so you can disagree with it on purpose.

**What the repo already had (your work, kept as it was):** the order and payment services, the outbox relay with the Redis cursor and the laggard sweep, the Razorpay client and gateway port, the HMAC middleware, the webhook inbox with the compare-and-set flip, and the audit service.

**What was added, following the July "provable money" plan:**

| Added | Choice made |
|---|---|
| Double-entry ledger | 3 legs per settlement (fee taken from the merchant's share) instead of the plan's 4; one merchant account; fee 2% (`PLATFORM_FEE_BPS=200`); balance enforced by a deferred trigger as well as in Go |
| Risk flags | 4 rules, flag at 50 points, stored on the payment row; no event emitted yet (that's an exercise) |
| Retries + DLQ | 3 retries at 1s, 2s, 4s; invalid input, not found and conflicts skip retries; dead letters stored by audit-service |
| Migrations on startup | a 100-line runner in `pkg/migrate` with an advisory lock, instead of adding golang-migrate as a dependency |
| Fault injection | 7 named points plus one per consumer, 14 crash scenarios plus a baseline, real processes killed with exit code 137 |
| Fake Razorpay | `tools/fakerazorpay`, the payment service's default `RAZORPAY_BASE_URL` locally |
| Skip-on-redelivery | `ExistsForOrder` before calling Razorpay, found by the harness |
| Read endpoints | `GET /orders/:id`, `GET /payments/:order_id`, `/ledger/*`, `/audit/events`, `/audit/dead-letters` |
| Small fixes | an invalid `DROP ... IF NOT EXISTS` in a down migration, typos in log lines, the Redpanda image moved to its Docker Hub copy, a 10 ms Kafka writer batch timeout (the default made every publish wait about a second) |

**Not built.** These are in the README's original description or the July plan, and not in the code: JWT auth and roles, rate limiting, the request-fingerprint middleware, the event contract registry, Prometheus metrics and OpenTelemetry tracing, Dockerfiles for the services, the LLM "intelligence" service (`/explain` and natural-language queries), refunds, and deployment. The README now lists them under "Not built yet" instead of describing them as done. The intelligence service was left out because it needs an LLM API key to build and test honestly.

## Exercises, from small to big

Each pattern section ends with its own exercise. Here they are in one list, smallest first, plus three bigger ones. Doing the first five will bring the Go back faster than reading.

1. **Layers:** test `GetOrderUsecase` with a fake repository that returns `ErrNotFound`.
2. **Outbox:** tune the sweep and explain why a grace of 0 is dangerous.
3. **Idempotency:** find the one write with no unique key or compare-and-set, and decide whether that's acceptable.
4. **Saga:** reason through handling `order.paid` and `payment.captured` both as "settle".
5. **Ledger:** add refunds under the key `refund:<payment id>`, with a test.
6. **Risk:** emit `payment.risk_flagged.v1` through the outbox and audit it.
7. **DLQ:** write `tools/replay` to republish a dead letter.
8. **Fault injection:** give the sweep its own fault point and a scenario that reaches it.

Bigger ones, if you want a weekend:

- **A second gateway.** Write a Stripe-shaped adapter for `gateway.Gateway` and a fake for it. If the usecase changes at all, ask yourself why.
- **Metrics.** Add a Prometheus counter for `outbox_events_published_total` and a gauge for relay lag (newest unpublished id minus the cursor). Watch the gauge jump during the `order-relay-publish` crash scenario.
- **The intelligence service, kept off the money path.** `GET /explain/:payment_id` gathers the payment row, its risk reasons, its ledger legs and its audit trail, and has an LLM explain the payment's life in plain English. The rule from your plan still holds: the LLM reads, it never decides.
