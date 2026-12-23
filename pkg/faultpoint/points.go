package faultpoint

// The named crash points. Keeping them as constants means a typo is a compile
// error instead of a fault point that silently never fires.
const (
	// order-service: inside the CreateOrder DB transaction.
	OrderAfterInsertBeforeOutbox = "order.create.after_order_insert_before_outbox"

	// pkg/outbox relay (used by order-service and payment-service).
	RelayAfterPublishBeforeMark = "relay.after_publish_before_mark"
	RelayAfterMarkBeforeCursor  = "relay.after_mark_before_cursor"

	// payment-service: creating a payment from order.created.
	PaymentAfterGatewayBeforeInsert = "payment.after_gateway_order_before_insert"

	// payment-service: inside the webhook DB transaction, then after commit.
	WebhookAfterInboxBeforeFlip     = "webhook.after_inbox_before_flip"
	WebhookAfterLedgerBeforeOutbox  = "webhook.after_ledger_before_outbox"
	WebhookAfterCommitBeforeRespond = "webhook.after_commit_before_respond"
)

// ConsumerAfterHandleBeforeCommit is the point between "my handler finished"
// and "I told Kafka I'm done". Each consumer has its own name, for example
// "consumer.payment.order_created.after_handle_before_commit".
func ConsumerAfterHandleBeforeCommit(consumerName string) string {
	return "consumer." + consumerName + ".after_handle_before_commit"
}
