package controller

import (
	"errors"
	"net/http"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/shopspring/decimal"
	"gorm.io/gorm"

	"gopay/payment-service/internal/risk"
	"gopay/payment-service/internal/usecase"
	"gopay/pkg/apperrors"
	"gopay/pkg/ledger"
)

type paymentResponse struct {
	ID              string          `json:"id"`
	OrderID         string          `json:"order_id"`
	CustomerID      string          `json:"customer_id"`
	Amount          decimal.Decimal `json:"amount"`
	Currency        string          `json:"currency"`
	Status          string          `json:"status"`
	Version         int             `json:"version"`
	RazorpayOrderID string          `json:"razorpay_order_id"`
	Risk            risk.Assessment `json:"risk"`
	CreatedAt       string          `json:"created_at"`
	UpdatedAt       string          `json:"updated_at"`
}

// PaymentController serves read-only views: one payment, and the ledger.
type PaymentController struct {
	getPayment *usecase.GetPaymentByOrderUsecase
	db         *gorm.DB
}

func NewPaymentController(getPayment *usecase.GetPaymentByOrderUsecase, db *gorm.DB) *PaymentController {
	return &PaymentController{getPayment: getPayment, db: db}
}

// GetByOrder handles GET /payments/:order_id.
func (c *PaymentController) GetByOrder(ctx *gin.Context) {
	p, err := c.getPayment.Execute(ctx.Request.Context(), ctx.Param("order_id"))
	if err != nil {
		status := http.StatusInternalServerError
		switch {
		case errors.Is(err, apperrors.ErrInvalidInput):
			status = http.StatusBadRequest
		case errors.Is(err, apperrors.ErrNotFound):
			status = http.StatusNotFound
		}
		ctx.JSON(status, gin.H{"error": http.StatusText(status)})
		return
	}
	ctx.JSON(http.StatusOK, paymentResponse{
		ID:              p.ID.String(),
		OrderID:         p.OrderID.String(),
		CustomerID:      p.CustomerID.String(),
		Amount:          p.Amount,
		Currency:        p.Currency,
		Status:          string(p.Status),
		Version:         p.Version,
		RazorpayOrderID: p.RazorpayOrderID,
		Risk:            p.Risk,
		CreatedAt:       p.CreatedAt.Format(time.RFC3339),
		UpdatedAt:       p.UpdatedAt.Format(time.RFC3339),
	})
}

// Verify handles GET /ledger/verify. An empty "violations" list is the
// whole point: the books balance.
func (c *PaymentController) Verify(ctx *gin.Context) {
	v, err := ledger.Verify(ctx.Request.Context(), c.db)
	if err != nil {
		ctx.JSON(http.StatusInternalServerError, gin.H{"error": "verify failed"})
		return
	}
	ctx.JSON(http.StatusOK, gin.H{"ok": len(v) == 0, "violations": v})
}

// Balances handles GET /ledger/balances.
func (c *PaymentController) Balances(ctx *gin.Context) {
	b, err := ledger.Balances(ctx.Request.Context(), c.db)
	if err != nil {
		ctx.JSON(http.StatusInternalServerError, gin.H{"error": "list balances failed"})
		return
	}
	ctx.JSON(http.StatusOK, gin.H{"balances": b})
}
