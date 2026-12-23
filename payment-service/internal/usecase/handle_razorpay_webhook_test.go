package usecase

import (
	"context"
	"testing"
)

type recordingWebhookRepo struct{ settled, failed int }

func (r *recordingWebhookRepo) SettleFromWebhook(context.Context, string, string, string) (bool, error) {
	r.settled++
	return true, nil
}
func (r *recordingWebhookRepo) FailFromWebhook(context.Context, string, string, string) (bool, error) {
	r.failed++
	return true, nil
}

func TestWebhookEventRouting(t *testing.T) {
	repo := &recordingWebhookRepo{}
	uc := NewHandleRazorpayWebhookUsecase(repo)
	ctx := context.Background()

	for _, ev := range []string{"payment.captured", "payment.failed", "order.paid", "refund.created"} {
		if _, err := uc.Execute(ctx, HandleRazorpayWebhookInput{EventID: "e", EventType: ev, RazorpayOrderID: "o"}); err != nil {
			t.Fatalf("%s: %v", ev, err)
		}
	}
	if repo.settled != 1 || repo.failed != 1 {
		t.Fatalf("settled=%d failed=%d; other events must be acknowledged and ignored", repo.settled, repo.failed)
	}
}
