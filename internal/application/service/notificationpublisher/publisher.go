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
// publisher marshals it DIRECTLY to JSON and forwards the bytes to
// the Kafka producer. NO envelope wrapping. Both ends of the
// send-notification topic must honour the same raw shape.
//
// CURRENT USAGE: NONE. This service is infrastructure groundwork —
// no business flow in this gateway calls Publish today. Future
// PRs (e.g., the direct-message-send handler that wants to fire a
// chat:direct:new notification when a message arrives) inject this
// service and call Publish via the project's standard async-publish
// pattern (fire-and-forget in a goroutine).
//
// Onion: depends only on the application-layer port (KafkaPublisher)
// and domain types (notification.NotificationEventData,
// messaging.TopicSendNotification). Sarama types never reach this
// package.
package notificationpublisher

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"socket-gateway-service/internal/application/port"
	"socket-gateway-service/internal/domain/messaging"
	"socket-gateway-service/internal/domain/notification"
)

// Service is the notification publisher. Stateless beyond the
// injected Kafka producer; safe for concurrent use.
type Service struct {
	publisher port.KafkaPublisher
}

// NewService wires the publisher from its single dependency.
func NewService(publisher port.KafkaPublisher) *Service {
	return &Service{publisher: publisher}
}

// Publish marshals the event and sends it to the send-notification
// topic synchronously (the underlying port.KafkaPublisher uses a
// Sarama SyncProducer with WaitForAll acks).
//
// Returns:
//   - nil on broker-acknowledged success.
//   - non-nil on marshal failure (programmer error — the DTO
//     should always be JSON-encodable), broker error, or context
//     cancellation. Callers decide whether to retry / log / fan to
//     an async path.
//
// PARTITION KEY: data.UserIDs[0] becomes the aggregateID for
// Kafka partition affinity. Same-user notifications pin to one
// partition → per-user ordering preserved at the broker level
// (matters once a consumer / provider treats ordering as
// meaningful). A nil/empty UserIDs would fall back to round-robin
// partitioning, losing per-user ordering — Validate rejects that
// case as a contract violation, so callers SHOULD never hit it.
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

	if err := s.publisher.Publish(ctx, messaging.TopicSendNotification, aggregateID, body); err != nil {
		return fmt.Errorf("notification publish: broker: %w", err)
	}
	return nil
}
