package usecase

import (
	"context"
	"fmt"
)

// Consumer-defined interface again: only what THIS usecase needs.
type WebhookPaymentRepository interface {
	SettleFromWebhook(ctx context.Context, eventID, razorpayOrderID, razorpayPaymentID string) (bool, error)
	FailFromWebhook(ctx context.Context, eventID, razorpayOrderID, reason string) (bool, error)
}

type HandleRazorpayWebhookInput struct {
	EventID, EventType, RazorpayOrderID, RazorpayPaymentID, FailureReason string
}

type HandleRazorpayWebhookResult struct {
	Applied bool // true = we flipped a payment; false = duplicate/unknown/ignored
}

type HandleRazorpayWebhookUsecase struct {
	repo WebhookPaymentRepository
}

func NewHandleRazorpayWebhookUsecase(repo WebhookPaymentRepository) *HandleRazorpayWebhookUsecase {
	return &HandleRazorpayWebhookUsecase{repo: repo}
}

func (u *HandleRazorpayWebhookUsecase) Execute(ctx context.Context, input HandleRazorpayWebhookInput) (HandleRazorpayWebhookResult, error) {
	switch input.EventType {
	case "payment.captured":
		applied, err := u.repo.SettleFromWebhook(ctx, input.EventID, input.RazorpayOrderID, input.RazorpayPaymentID)
		if err != nil {
			return HandleRazorpayWebhookResult{}, fmt.Errorf("settle from webhook: %w", err)
		}
		return HandleRazorpayWebhookResult{
			Applied: applied,
		}, nil
	case "payment.failed":
		applied, err := u.repo.FailFromWebhook(ctx, input.EventID, input.RazorpayOrderID, input.FailureReason)
		if err != nil {
			return HandleRazorpayWebhookResult{}, fmt.Errorf("fail from webhook: %w", err)

		}
		return HandleRazorpayWebhookResult{
			Applied: applied,
		}, nil
	default:
		//signed ,genuine, acknowladge and move on
		return HandleRazorpayWebhookResult{Applied: false}, nil
	}

}
