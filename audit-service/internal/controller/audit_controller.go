package controller

import (
	"context"
	"net/http"
	"strconv"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"

	"gopay/audit-service/internal/entity"
)

type AuditReader interface {
	List(ctx context.Context, aggregateID *uuid.UUID, afterID int64, limit int) ([]entity.AuditEvent, error)
	ListDeadLetters(ctx context.Context, limit int) ([]entity.DeadLetter, error)
}

type AuditController struct {
	repo AuditReader
}

func NewAuditController(repo AuditReader) *AuditController {
	return &AuditController{repo: repo}
}

func (c *AuditController) Live(ctx *gin.Context) {
	ctx.JSON(http.StatusOK, gin.H{"status": "ok", "service": "audit-service"})
}

// Events handles GET /audit/events?aggregate_id=<order id>&after_id=0&limit=50.
// The response's next_after_id is what you pass for the next page.
func (c *AuditController) Events(ctx *gin.Context) {
	var aggregateID *uuid.UUID
	if raw := ctx.Query("aggregate_id"); raw != "" {
		id, err := uuid.Parse(raw)
		if err != nil {
			ctx.JSON(http.StatusBadRequest, gin.H{"error": "aggregate_id must be a UUID"})
			return
		}
		aggregateID = &id
	}
	afterID, _ := strconv.ParseInt(ctx.DefaultQuery("after_id", "0"), 10, 64)
	limit := clampLimit(ctx.DefaultQuery("limit", "50"))

	events, err := c.repo.List(ctx.Request.Context(), aggregateID, afterID, limit)
	if err != nil {
		ctx.JSON(http.StatusInternalServerError, gin.H{"error": "internal error"})
		return
	}
	next := afterID
	if len(events) > 0 {
		next = events[len(events)-1].ID
	}
	ctx.JSON(http.StatusOK, gin.H{"events": events, "next_after_id": next})
}

// DeadLetters handles GET /audit/dead-letters?limit=50.
func (c *AuditController) DeadLetters(ctx *gin.Context) {
	letters, err := c.repo.ListDeadLetters(ctx.Request.Context(), clampLimit(ctx.DefaultQuery("limit", "50")))
	if err != nil {
		ctx.JSON(http.StatusInternalServerError, gin.H{"error": "internal error"})
		return
	}
	ctx.JSON(http.StatusOK, gin.H{"dead_letters": letters})
}

func clampLimit(raw string) int {
	n, err := strconv.Atoi(raw)
	if err != nil || n <= 0 {
		return 50
	}
	if n > 500 {
		return 500
	}
	return n
}
