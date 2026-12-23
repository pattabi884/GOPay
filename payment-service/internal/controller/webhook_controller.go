package controller

import (
	"log/slog"
	"net/http"

	"github.com/gin-gonic/gin"

	"gopay/payment-service/internal/usecase"
	"gopay/pkg/faultpoint"
)

type WebhookController struct {
	logger               *slog.Logger
	handleWebhookUsecase *usecase.HandleRazorpayWebhookUsecase
}

func NewWebhookController(logger *slog.Logger, handleWebhookUsecase *usecase.HandleRazorpayWebhookUsecase) *WebhookController {
	return &WebhookController{
		logger:               logger,
		handleWebhookUsecase: handleWebhookUsecase,
	}
}

type razorpayWebhookPayload struct {
	Event   string `json:"event"`
	Payload struct {
		Payment struct {
			Entity struct {
				ID               string `json:"id"`
				OrderID          string `json:"order_id"`
				ErrorDescription string `json:"error_description"`
			} `json:"entity"`
		} `json:"payment"`
	} `json:"payload"`
}

// access reads like the JSON path p.payload.Payment.Entity.OrderID

func (w *WebhookController) HandleRazorpay(ctx *gin.Context) {
	eventID := ctx.GetHeader("x-razorpay-event-id")
	if eventID == "" {
		//middleware was passed but still invalid
		ctx.JSON(http.StatusBadRequest, gin.H{"error": "missing event id"})
		return
	}
	var payload razorpayWebhookPayload
	if err := ctx.ShouldBindJSON(&payload); err != nil {
		//body is restored by middleware io.NopCloser( bytes.NewBuffer(body))
		ctx.JSON(http.StatusBadRequest, gin.H{"error": "invalid payload"})
		return

	}
	result, err := w.handleWebhookUsecase.Execute(ctx.Request.Context(), usecase.HandleRazorpayWebhookInput{
		EventID:           eventID,
		EventType:         payload.Event,
		RazorpayOrderID:   payload.Payload.Payment.Entity.OrderID,
		RazorpayPaymentID: payload.Payload.Payment.Entity.ID,
		FailureReason:     payload.Payload.Payment.Entity.ErrorDescription,
	})
	if err != nil {
		//error (DB down or conflict) Internal server 5xx
		// Our transaction rolled back, and a non-2xx makes Razorpay retry.
		w.logger.Error("handle razorpay webhook", slog.String("error", err.Error()))
		ctx.JSON(http.StatusInternalServerError, gin.H{"error": "internal error"})
		return
	}
	// Crash here: our transaction is committed but Razorpay never gets its
	// 200, so it sends the same webhook again. The inbox row (unique
	// event_id) turns that retry into a no-op.
	faultpoint.Hit(faultpoint.WebhookAfterCommitBeforeRespond)

	w.logger.Info("razorpay webhook handled",
		slog.String("event", payload.Event),
		slog.String("event_id", eventID),
		slog.Bool("applied", result.Applied), // false = duplicate/unknown = fine
	)
	ctx.Status(http.StatusOK) // applied OR duplicate OR uninteresting event: all 200
}
