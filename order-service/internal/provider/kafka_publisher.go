package provider

import (
	"context"
	"log/slog"
	"strconv"
	"time"

	"github.com/segmentio/kafka-go"

	"gopay/pkg/kafkax"
	"gopay/pkg/outbox"
)

// KafkaPublisher is the outbox relay's Publisher: it turns one outbox row
// into one Kafka message.
type KafkaPublisher struct {
	writer *kafka.Writer
	logger *slog.Logger
}

func NewKafkaPublisher(brokers []string, logger *slog.Logger) *KafkaPublisher {
	// acks=all and synchronous: Publish returns only once Kafka has the
	// message durably, so the relay can safely mark the row published.
	return &KafkaPublisher{writer: kafkax.NewWriter(brokers), logger: logger}
}

func (p *KafkaPublisher) Publish(ctx context.Context, event outbox.Event) error {
	msg := kafka.Message{
		Topic: eventTopic(event.EventType),
		// Keying by order id puts every event of one order on the same
		// partition, so they are read in the order they were written.
		Key:   []byte(event.AggregateID.String()),
		Value: event.Payload,
		Time:  time.Now().UTC(),
		Headers: []kafka.Header{
			{Key: "event_type", Value: []byte(event.EventType)},
			{Key: "event_id", Value: []byte(strconv.FormatInt(event.ID, 10))},
		},
	}
	if err := p.writer.WriteMessages(ctx, msg); err != nil {
		return err
	}
	p.logger.Info("kafka event published",
		slog.Int64("event_id", event.ID),
		slog.String("event_type", event.EventType),
		slog.String("topic", msg.Topic),
	)
	return nil
}

func (p *KafkaPublisher) Close() error {
	return p.writer.Close()
}

func eventTopic(eventType string) string {
	switch eventType {
	case "order.created.v1":
		return "order.created"
	default:
		return eventType
	}
}
