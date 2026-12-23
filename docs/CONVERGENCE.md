# Convergence matrix

Produced by `make chaos` (tools/chaos). Each row crashes one service at one line with `os.Exit(137)`,
restarts it, and waits until every check passes: one order, the right final status, one payment,
exactly one outbox event, exactly one ledger settlement (none for a failed payment), a clean
`/ledger/verify`, and each event in the audit trail exactly once.

Run on 2026-12-23 04:00 UTC, linux/amd64, go1.27.5. Time is from the first request to the last check passing.

| # | Scenario | Crash point | Service | Payment | Crashed | Converged | Time |
|---|---|---|---|---|---|---|---|
| 0 | baseline | `—` | payment-service | captured | n/a | ✓ | 1.1s |
| 1 | order-tx | `order.create.after_order_insert_before_outbox` | order-service | captured | ✓ | ✓ | 10.3s |
| 2 | order-relay-publish | `relay.after_publish_before_mark` | order-service | captured | ✓ | ✓ | 10.3s |
| 3 | order-relay-cursor | `relay.after_mark_before_cursor` | order-service | captured | ✓ | ✓ | 10.3s |
| 4 | pay-consume | `consumer.payment.order_created.after_handle_before_commit` | payment-service | captured | ✓ | ✓ | 800ms |
| 5 | pay-gateway | `payment.after_gateway_order_before_insert` | payment-service | captured | ✓ | ✓ | 10.5s |
| 6 | webhook-inbox | `webhook.after_inbox_before_flip` | payment-service | captured | ✓ | ✓ | 1.6s |
| 7 | webhook-ledger | `webhook.after_ledger_before_outbox` | payment-service | captured | ✓ | ✓ | 1.3s |
| 8 | webhook-respond | `webhook.after_commit_before_respond` | payment-service | captured | ✓ | ✓ | 800ms |
| 9 | pay-relay-publish | `relay.after_publish_before_mark` | payment-service | captured | ✓ | ✓ | 1.4s |
| 10 | pay-relay-cursor | `relay.after_mark_before_cursor` | payment-service | captured | ✓ | ✓ | 800ms |
| 11 | order-consume-settled | `consumer.order.payment_settled.after_handle_before_commit` | order-service | captured | ✓ | ✓ | 6.6s |
| 12 | order-consume-failed | `consumer.order.payment_failed.after_handle_before_commit` | order-service | failed | ✓ | ✓ | 1.1s |
| 13 | webhook-inbox-failed | `webhook.after_inbox_before_flip` | payment-service | failed | ✓ | ✓ | 6.2s |
| 14 | audit-consume | `consumer.audit.payment_settled.after_handle_before_commit` | audit-service | captured | ✓ | ✓ | 1.4s |

Rows near 10s are the Kafka consumer-group session timeout: when a consumer dies without
saying goodbye, the broker waits 10s (pkg/kafkax.NewReader) before giving its partitions to the
restarted process. Nothing is lost while it waits; the messages are simply delivered a bit later.

## What each crash leaves behind, and what repairs it

0. **baseline**: No crash. The happy path, for comparison.
1. **order-tx**: Order row inserted but not committed. Postgres rolls the transaction back, the client's POST fails, the client retries and exactly one order exists.
2. **order-relay-publish**: order.created is in Kafka but the outbox row still says unpublished. The relay publishes it again after restart; payment-service's ON CONFLICT (order_id) and audit's UNIQUE (event_type, event_id) absorb the duplicate.
3. **order-relay-cursor**: Row marked published, Redis cursor not advanced. The next poll skips published rows, so the stale cursor costs nothing.
4. **pay-consume**: Payment row written, Kafka offset not committed. Kafka redelivers order.created; the insert hits ON CONFLICT (order_id) and does nothing.
5. **pay-gateway**: Razorpay order created, no payment row. Redelivery creates a second Razorpay order and stores that one. The first is an orphan nobody can pay: harmless, by design.
6. **webhook-inbox**: Inbox row inserted inside an open transaction. The crash rolls it back with everything else; Razorpay retries the webhook and it is processed from scratch.
7. **webhook-ledger**: Status flipped and ledger posted, outbox not written, nothing committed. All of it rolls back together; the retry redoes all of it once.
8. **webhook-respond**: Everything committed, Razorpay never got its 200. It resends the same event id; the inbox UNIQUE (event_id) makes the resend a no-op, so the ledger still has one settlement.
9. **pay-relay-publish**: payment.settled is in Kafka but its outbox row says unpublished. It is published twice; order-service's compare-and-set (only pending -> confirmed) ignores the second.
10. **pay-relay-cursor**: payment.settled marked published, cursor stale. Harmless, as for order-service.
11. **order-consume-settled**: Order confirmed, offset not committed. Redelivered payment.settled finds the order already confirmed: MarkConfirmed returns updated=false, no error.
12. **order-consume-failed**: Order cancelled, offset not committed. The redelivery is a no-op for the same reason.
13. **webhook-inbox-failed**: Same crash as webhook-inbox, on the failure path: no money may move, so the ledger must stay empty for this payment.
14. **audit-consume**: Audit row written, offset not committed. The redelivered event hits UNIQUE (event_type, event_id); still one audit row.
