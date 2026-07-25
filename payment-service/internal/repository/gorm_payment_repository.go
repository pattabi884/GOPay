package repository

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/shopspring/decimal"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"

	"gopay/payment-service/internal/entity"
	"gopay/pkg/apperrors"
)

type GormPaymentRepository struct {
	db *gorm.DB
}

func NewGormPaymentRepository(db *gorm.DB) *GormPaymentRepository {
	return &GormPaymentRepository{db: db}
}

type paymentModel struct {
	ID              uuid.UUID       `gorm:"type:uuid;primaryKey"`
	OrderID         uuid.UUID       `gorm:"type:uuid;not null;uniqueIndex"`
	CustomerID      uuid.UUID       `gorm:"type:uuid;not null"`
	Amount          decimal.Decimal `gorm:"type:numeric(12,2);not null"`
	Currency        string          `gorm:"type:varchar(3);not null"`
	Status          string          `gorm:"type:varchar(20);not null"`
	Version         int             `gorm:"not null"`
	RazorpayOrderID *string         `gorm:"type:text"`
	CreatedAt       time.Time       `gorm:"not null"`
	UpdatedAt       time.Time       `gorm:"not null"`
}

type outboxEventModel struct {
	ID          int64     `gorm:"primaryKey"`
	AggregateID uuid.UUID `gorm:"type:uuid;not null"`
	EventType   string    `gorm:"type:varchar(100);not null"`
	Payload     []byte    `gorm:"type:jsonb;not null"`
	Published   bool      `gorm:"not null;default:false"`
	CreatedAt   time.Time `gorm:"not null"`
}

func (paymentModel) TableName() string {
	return "payments"
}

func (outboxEventModel) TableName() string {
	return "outbox_events"
}

type webhookEventModel struct {
	ID         int64     `gorm:"primaryKey"`
	EventID    string    `gorm:"type:text;not null;uniqueIndex"`
	EventType  string    `gorm:"type:text;not null"`
	ReceivedAt time.Time `gorm:"not null"`
}

func (webhookEventModel) TableName() string {
	return "webhook_events"
}

func (r *GormPaymentRepository) CreateProcessingIfNotExists(ctx context.Context, payment entity.Payment) (bool, error) {

	model := toPaymentModel(payment)
	created := false
	//same idempotency as always if exists then dont do anything
	err := r.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		result := tx.Clauses(clause.OnConflict{
			Columns:   []clause.Column{{Name: "order_id"}},
			DoNothing: true,
		}).Create(&model)

		if result.Error != nil {
			return fmt.Errorf("insert processing payment: %v: %w", result.Error, apperrors.ErrInternal)
		}

		if result.RowsAffected == 0 {
			return nil
		}
		created = true

		return nil
	})
	if err != nil {
		return false, fmt.Errorf("create processing payment transaction: %w", err)
	}

	return created, nil
}

func toPaymentModel(payment entity.Payment) paymentModel {
	//we use a pointer to a string here as it can hold a null value(nil) if it was a regualr
	//string then it will bleed into the db model and store "" for the legacy payments as "" is a legit string and nil -> NULL
	var razorpayOrderID *string
	if payment.RazorpayOrderID != "" {
		razorpayOrderID = &payment.RazorpayOrderID
	}
	return paymentModel{
		ID:              payment.ID,
		OrderID:         payment.OrderID,
		CustomerID:      payment.CustomerID,
		Amount:          payment.Amount,
		Currency:        payment.Currency,
		Status:          string(payment.Status),
		Version:         payment.Version,
		RazorpayOrderID: razorpayOrderID,
		CreatedAt:       payment.CreatedAt,
		UpdatedAt:       payment.UpdatedAt,
	}
}

func (r *GormPaymentRepository) applyWebhookOutcome(
	ctx context.Context,
	eventID, razorpayOrderID string,
	inboxEventType string, // ← new: the webhook's own type, for the inbox record
	targetStatus entity.PaymentStatus,
	buildPayload func(entity.Payment) (json.RawMessage, string, error),
) (bool, error) {
	applied := false

	err := r.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {

		// STEP 1 — INBOX. The unique constraint on event_id is the dedup.
		// Duplicate delivery → conflict fires → RowsAffected 0 → return nil:
		// tx commits having done NOTHING else. check-and-act in one atom.
		inbox := webhookEventModel{EventID: eventID, EventType: inboxEventType, ReceivedAt: time.Now().UTC()}
		res := tx.Clauses(clause.OnConflict{
			Columns:   []clause.Column{{Name: "event_id"}},
			DoNothing: true,
		}).Create(&inbox)
		if res.Error != nil {
			return fmt.Errorf("insert webhook inbox: %v: %w", res.Error, apperrors.ErrInternal)
		}
		if res.RowsAffected == 0 {
			return nil // seen this exact delivery before — idempotent no-op
		}

		// STEP 2 — CAS FLIP. Your MarkConfirmed, keyed by razorpay_order_id.
		// WHERE status='processing' makes the transition one-way and one-time.
		// map[string]any, NOT a struct — struct Updates silently drop zero values.
		res = tx.Model(&paymentModel{}).
			Where("razorpay_order_id = ? AND status = ?", razorpayOrderID, entity.PaymentStatusProcessing).
			Updates(map[string]any{
				"status":     string(targetStatus),
				"version":    gorm.Expr("version + 1"),
				"updated_at": time.Now().UTC(),
			})
		if res.Error != nil {
			return fmt.Errorf("flip payment status: %v: %w", res.Error, apperrors.ErrInternal)
		}

		if res.RowsAffected == 0 {
			// DIAGNOSE — the MarkConfirmed discipline:
			var existing paymentModel
			err := tx.Where("razorpay_order_id = ?", razorpayOrderID).First(&existing).Error
			if errors.Is(err, gorm.ErrRecordNotFound) {
				// A webhook for an order we never recorded — the Day 4
				// orphan's ghost, or someone else's order. Log, ack, done.
				// (Inbox row still commits: we HAVE handled this event.)
				return nil
			}
			if err != nil {
				return fmt.Errorf("load payment for diagnosis: %v: %w", err, apperrors.ErrInternal)
			}
			if existing.Status == string(targetStatus) {
				return nil // already flipped by an earlier delivery — no-op
			}
			// processing→completed requested but row says 'failed' (or vice
			// versa): contradictory webhooks. Rollback EVERYTHING including
			// the inbox row — this needs eyes, and a retry that fails loudly.
			return fmt.Errorf("payment in status %s cannot become %s: %w",
				existing.Status, targetStatus, apperrors.ErrConflict)
		}
		applied = true

		// STEP 3 — OUTBOX, same tx. Load the flipped row, build the event
		// your order-service already knows how to consume.
		var flipped paymentModel
		if err := tx.Where("razorpay_order_id = ?", razorpayOrderID).First(&flipped).Error; err != nil {
			return fmt.Errorf("load flipped payment: %v: %w", err, apperrors.ErrInternal)
		}
		payload, eventType, err := buildPayload(toPaymentEntity(flipped))
		if err != nil {
			return err
		}
		outbox := outboxEventModel{
			AggregateID: flipped.OrderID, EventType: eventType,
			Payload: payload, Published: false, CreatedAt: time.Now().UTC(),
		}
		if err := tx.Create(&outbox).Error; err != nil {
			return fmt.Errorf("insert webhook outbox event: %v: %w", err, apperrors.ErrInternal)
		}
		return nil
		// Commit: inbox + flip + outbox become true TOGETHER, or not at all.
		// Week 3 will crash between these lines and prove exactly that.
	})
	if err != nil {
		return false, fmt.Errorf("apply webhook outcome: %w", err)
	}
	return applied, nil
}

func toPaymentEntity(model paymentModel) entity.Payment {
	// nil pointer → "" — the safe direction. Check BEFORE dereferencing;
	razorpayOrderID := ""
	if model.RazorpayOrderID != nil {
		razorpayOrderID = *model.RazorpayOrderID
	}
	return entity.Payment{
		ID:              model.ID,
		OrderID:         model.OrderID,
		CustomerID:      model.CustomerID,
		Amount:          model.Amount,
		Currency:        model.Currency,
		Status:          entity.PaymentStatus(model.Status), // string → named type: conversion
		Version:         model.Version,
		RazorpayOrderID: razorpayOrderID,
		CreatedAt:       model.CreatedAt,
		UpdatedAt:       model.UpdatedAt,
	}
}

func (r *GormPaymentRepository) SettleFromWebhook(ctx context.Context, eventID, razorpayOrderID, razorpayPaymentID string) (bool, error) {
	return r.applyWebhookOutcome(ctx, eventID, razorpayOrderID, "payment.captured", entity.PaymentStatusCompleted,
		func(p entity.Payment) (json.RawMessage, string, error) {
			payload, err := json.Marshal(entity.NewPaymentSettledPayload(p))
			if err != nil {
				return nil, "", fmt.Errorf("marshal payment settled payload: %v: %w", err, apperrors.ErrInternal)
			}
			return payload, entity.PaymentSettledEventType, nil
		})
}

func (r *GormPaymentRepository) FailFromWebhook(ctx context.Context, eventID, razorpayOrderID, reason string) (bool, error) {
	return r.applyWebhookOutcome(ctx, eventID, razorpayOrderID, "payment.failed", entity.PaymentStatusFailed,
		func(p entity.Payment) (json.RawMessage, string, error) {
			payload, err := json.Marshal(entity.NewPaymentFailedPayload(p, reason))
			if err != nil {
				return nil, "", fmt.Errorf("marshal payment failed payload: %v: %w", err, apperrors.ErrInternal)
			}
			return payload, entity.PaymentFailedEventType, nil
		})
}
