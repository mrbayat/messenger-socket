// Package notificationpublisher is the SEND-side of the
// send-notification topic — the publisher counterpart of the
// sendnotification consumer.
//
// =====================================================================
//  DELIBERATE DEPARTURE FROM THE messaging.KafkaEnvelope[T] PATTERN
// =====================================================================
//
// Mirror of the consumer-side departure: callers that publish a
// notification hand a *notification.NotificationEventData; the
// publisher marshals it DIRECTLY to JSON and enqueues the bytes into
// the NotificationBuffer. NO envelope wrapping. Both ends of the
// send-notification topic must honour the same raw shape.
//
// Onion: depends only on the domain NotificationBuffer interface and
// domain types (notification.NotificationEventData). Sarama types
// never reach this package. The buffer flushes batches to Kafka via
// the infrastructure SyncProducer.
package notificationpublisher

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"socket-gateway-service/internal/domain/notification"
)

// Service is the notification publisher. Stateless beyond the
// injected buffer; safe for concurrent use.
type Service struct {
	buffer notification.NotificationBuffer
}

// NewService wires the publisher from its single dependency.
func NewService(buffer notification.NotificationBuffer) *Service {
	return &Service{buffer: buffer}
}

// Publish marshals the event and enqueues it on the notification
// buffer. The buffer flushes to the send-notification topic in
// batches (size or time threshold) via SyncProducer.SendMessages.
//
// Returns:
//   - nil when the message was accepted into the buffer.
//   - non-nil on marshal failure, validation failure, buffer
//     backpressure (channel full), buffer shutdown, or context
//     cancellation. Callers decide whether to retry / log / fan to
//     an async path.
//
// PARTITION KEY: data.UserIDs[0] becomes the Kafka message key so
// same-user notifications pin to one partition → per-user ordering
// preserved at the broker level. Validate rejects empty UserIDs.
//
// CRITICAL: Publish does NOT wrap the event in
// messaging.KafkaEnvelope. The bytes on the wire ARE
// json.Marshal(data) — same raw shape the consumer expects.
func (s *Service) Publish(ctx context.Context, data *notification.NotificationEventData) error {
	if data == nil {
		return errors.New("notification publish: nil event")
	}
	// Defensive contract-check at the publish boundary: same
	// invariants the consumer-side handler enforces. Publishing
	// invalid events would propagate the error to the consumer
	// instead of catching it at the originating service.
	if err := notification.Validate(data); err != nil {
		return fmt.Errorf("notification publish: validate: %w", err)
	}

	body, err := json.Marshal(data)
	if err != nil {
		// Programmer error — the DTO should always be JSON-
		// encodable. Surface so the caller logs the bug.
		return fmt.Errorf("notification publish: marshal: %w", err)
	}

	// aggregateID = the first userID. Validate guarantees
	// UserIDs[0] is a non-empty string by this point.
	aggregateID := data.UserIDs[0]

	if err := s.buffer.Send(ctx, aggregateID, body); err != nil {
		return fmt.Errorf("notification publish: buffer: %w", err)
	}
	return nil
}
