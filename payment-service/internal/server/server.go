package server

import (
	"github.com/gin-gonic/gin"

	"gopay/payment-service/internal/controller"
)

func NewRouter(
	healthController *controller.HealthController,
	webhookController *controller.WebhookController,
	paymentController *controller.PaymentController,
	verifyRazorpay gin.HandlerFunc,
) *gin.Engine {
	router := gin.New()

	router.Use(gin.Recovery())

	router.GET("/healthz/live", healthController.Live)
	// Handlers run left to right: verifyRazorpay checks the signature and
	// either aborts with 401 or calls c.Next() to reach the controller.
	router.POST("/webhooks/razorpay", verifyRazorpay, webhookController.HandleRazorpay)

	router.GET("/payments/:order_id", paymentController.GetByOrder)
	router.GET("/ledger/verify", paymentController.Verify)
	router.GET("/ledger/balances", paymentController.Balances)

	return router
}
