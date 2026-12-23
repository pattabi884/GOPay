package main

import "gopay/pkg/faultpoint"

// scenario is one row of the convergence matrix: crash THIS service at THIS
// line, during a payment that ends THIS way, and check everything recovers.
type scenario struct {
	Name    string // short id, used with -only
	Service string // which process gets FAULT_POINT
	Point   string // "" = no crash (the baseline)
	Outcome string // "captured" or "failed": what the fake customer does
	// LeftBehind explains, in plain words, the half-done state the crash
	// leaves and which mechanism repairs it. It goes into the matrix.
	LeftBehind string
	// ExpectOrphans is how many extra Razorpay orders the crash is expected
	// to create (only the "after gateway, before insert" crash makes one).
	ExpectOrphans int
}

const (
	svcOrder   = "order-service"
	svcPayment = "payment-service"
	svcAudit   = "audit-service"
)

var scenarios = []scenario{
	{Name: "baseline", Service: svcPayment, Point: "", Outcome: "captured",
		LeftBehind: "No crash. The happy path, for comparison."},

	{Name: "order-tx", Service: svcOrder, Point: faultpoint.OrderAfterInsertBeforeOutbox, Outcome: "captured",
		LeftBehind: "Order row inserted but not committed. Postgres rolls the transaction back, the client's POST fails, the client retries and exactly one order exists."},
	{Name: "order-relay-publish", Service: svcOrder, Point: faultpoint.RelayAfterPublishBeforeMark, Outcome: "captured",
		LeftBehind: "order.created is in Kafka but the outbox row still says unpublished. The relay publishes it again after restart; payment-service's ON CONFLICT (order_id) and audit's UNIQUE (event_type, event_id) absorb the duplicate."},
	{Name: "order-relay-cursor", Service: svcOrder, Point: faultpoint.RelayAfterMarkBeforeCursor, Outcome: "captured",
		LeftBehind: "Row marked published, Redis cursor not advanced. The next poll skips published rows, so the stale cursor costs nothing."},

	{Name: "pay-consume", Service: svcPayment, Point: faultpoint.ConsumerAfterHandleBeforeCommit("payment.order_created"), Outcome: "captured",
		LeftBehind: "Payment row written, Kafka offset not committed. Kafka redelivers order.created; the insert hits ON CONFLICT (order_id) and does nothing."},
	{Name: "pay-gateway", Service: svcPayment, Point: faultpoint.PaymentAfterGatewayBeforeInsert, Outcome: "captured", ExpectOrphans: 1,
		LeftBehind: "Razorpay order created, no payment row. Redelivery creates a second Razorpay order and stores that one. The first is an orphan nobody can pay: harmless, by design."},
	{Name: "webhook-inbox", Service: svcPayment, Point: faultpoint.WebhookAfterInboxBeforeFlip, Outcome: "captured",
		LeftBehind: "Inbox row inserted inside an open transaction. The crash rolls it back with everything else; Razorpay retries the webhook and it is processed from scratch."},
	{Name: "webhook-ledger", Service: svcPayment, Point: faultpoint.WebhookAfterLedgerBeforeOutbox, Outcome: "captured",
		LeftBehind: "Status flipped and ledger posted, outbox not written, nothing committed. All of it rolls back together; the retry redoes all of it once."},
	{Name: "webhook-respond", Service: svcPayment, Point: faultpoint.WebhookAfterCommitBeforeRespond, Outcome: "captured",
		LeftBehind: "Everything committed, Razorpay never got its 200. It resends the same event id; the inbox UNIQUE (event_id) makes the resend a no-op, so the ledger still has one settlement."},
	{Name: "pay-relay-publish", Service: svcPayment, Point: faultpoint.RelayAfterPublishBeforeMark, Outcome: "captured",
		LeftBehind: "payment.settled is in Kafka but its outbox row says unpublished. It is published twice; order-service's compare-and-set (only pending -> confirmed) ignores the second."},
	{Name: "pay-relay-cursor", Service: svcPayment, Point: faultpoint.RelayAfterMarkBeforeCursor, Outcome: "captured",
		LeftBehind: "payment.settled marked published, cursor stale. Harmless, as for order-service."},

	{Name: "order-consume-settled", Service: svcOrder, Point: faultpoint.ConsumerAfterHandleBeforeCommit("order.payment_settled"), Outcome: "captured",
		LeftBehind: "Order confirmed, offset not committed. Redelivered payment.settled finds the order already confirmed: MarkConfirmed returns updated=false, no error."},
	{Name: "order-consume-failed", Service: svcOrder, Point: faultpoint.ConsumerAfterHandleBeforeCommit("order.payment_failed"), Outcome: "failed",
		LeftBehind: "Order cancelled, offset not committed. The redelivery is a no-op for the same reason."},
	{Name: "webhook-inbox-failed", Service: svcPayment, Point: faultpoint.WebhookAfterInboxBeforeFlip, Outcome: "failed",
		LeftBehind: "Same crash as webhook-inbox, on the failure path: no money may move, so the ledger must stay empty for this payment."},

	{Name: "audit-consume", Service: svcAudit, Point: faultpoint.ConsumerAfterHandleBeforeCommit("audit.payment_settled"), Outcome: "captured",
		LeftBehind: "Audit row written, offset not committed. The redelivered event hits UNIQUE (event_type, event_id); still one audit row."},
}
