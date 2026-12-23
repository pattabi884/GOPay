package entity

import (
	"encoding/json"
	"time"

	"github.com/google/uuid"
)

type AuditEvent struct {
	ID          int64           `json:"id"`
	EventID     int64           `json:"event_id"`
	EventType   string          `json:"event_type"`
	AggregateID uuid.UUID       `json:"aggregate_id"`
	Topic       string          `json:"topic"`
	Payload     json.RawMessage `json:"payload"`
	RecordedAt  time.Time       `json:"recorded_at"`
}

func NewAuditEvent(eventID int64, eventType, topic string, aggregateID uuid.UUID, payload json.RawMessage) AuditEvent {
	return AuditEvent{
		EventID:     eventID,
		EventType:   eventType,
		AggregateID: aggregateID,
		Topic:       topic,
		Payload:     payload,
		RecordedAt:  time.Now().UTC(),
	}
}
