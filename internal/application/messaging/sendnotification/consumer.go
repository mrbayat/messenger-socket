// Package sendnotification is the Kafka consumer (TopicHandler
// impl) for the send-notification topic.
//
// =====================================================================
//  DELIBERATE DEPARTURE FROM THE messaging.KafkaEnvelope[T] PATTERN
// =====================================================================
//
// EVERY OTHER Kafka consumer in this gateway calls
// messaging.DecodeEnvelope[T](value) inside Handle, unwrapping the
// project-standard {id, action, data, timestamp, metadata} envelope
// and extracting envelope.Data. THIS ONE DOES NOT. The Kafka
// message body on send-notification IS the
// notification.NotificationEventData directly — no envelope.
//
// The departure is intentional: the producer of this topic owns a
// different cross-platform contract (shared with mobile push
// providers and other services) and pinned the bare raw shape.
// Wrapping it in this gateway's envelope here would diverge.
//
// IF you are tempted to "fix" this by reaching for DecodeEnvelope:
//   - DON'T. The producer side
//     (internal/application/service/notificationpublisher) also
//     marshals raw. Adding the envelope here breaks both ends.
//   - The departure is mirrored on the consumer + publisher; the
//     two MUST stay in lock-step.
//
// Four-layer chain owned by separate packages:
//
//   Consumer (this file)        — parses raw bytes → DTO
//   ↓
//   Handler (notificationhandler) — validates + delegates
//   ↓
//   Dispatcher (notificationdispatcher) — registry lookup + per-user fan-out
//   ↓
//   Provider (port.NotificationProvider) — actually delivers
//
// Onion: depends only on application-layer ports and domain types.
// Sarama types never reach this package; raw []byte enters via
// port.TopicHandler.Handle.
package sendnotification

import (
	"context"
	"encoding/json"
	"fmt"

	"socket-gateway-service/internal/application/port"
	"socket-gateway-service/internal/application/service/notificationhandler"
	"socket-gateway-service/internal/domain/messaging"
	"socket-gateway-service/internal/domain/notification"
	"socket-gateway-service/pkg/logger"
)

// Consumer implements port.TopicHandler for the send-notification
// topic. Stateless beyond the injected handler; shared across the
// consumer-group session.
//
// Named "Consumer" (not "Handler") to make the four-layer
// separation obvious at the call site: this struct is the
// transport layer; the notificationhandler.Service is the
// application-layer handler it delegates to.
type Consumer struct {
	handler *notificationhandler.Service
}

// NewConsumer wires the transport layer from its single dependency.
func NewConsumer(handler *notificationhandler.Service) *Consumer {
	return &Consumer{handler: handler}
}

// Topic returns the Kafka topic this consumer subscribes to.
func (*Consumer) Topic() string { return messaging.TopicSendNotification }

// Handle is the TopicHandler entry point — receives the raw Kafka
// message body and dispatches into the application chain.
//
// THE DELIBERATE-DEPARTURE POINT: json.Unmarshal targets
// notification.NotificationEventData DIRECTLY. NO
// messaging.DecodeEnvelope, NO envelope.Data extraction. See the
// package-level doc comment above for the rationale.
//
// Failure policy (matches kafka.ConsumerRunner contract):
//   - Empty body / parse failure → return wrapped error; runner
//     logs to stderr + marks the offset (skip). The consumer
//     keeps running; one bad message never crashes the group.
//   - Panic inside Handle → runner's safeHandle recovers + skips
//     the message; the consumer-group session survives.
//   - Validation failure / per-user provider failure → already
//     log+continue inside notificationhandler.Service /
//     notificationdispatcher.Service. Handle returns nil because
//     those outcomes are HANDLED (logged + skipped); the runner
//     doesn't need to surface them again.
func (c *Consumer) Handle(ctx context.Context, value []byte) error {
	if len(value) == 0 {
		// Defensive: empty message body. Return err so the runner
		// logs + skips; never crash. The producer SHOULD never
		// send empty bodies.
		return fmt.Errorf("send-notification: empty message body")
	}

	// RAW unmarshal — the deliberate departure. NOT
	// messaging.DecodeEnvelope[T]. See package + struct docs for
	// the full rationale.
	var data notification.NotificationEventData
	if err := json.Unmarshal(value, &data); err != nil {
		// Parse failure. Return err so the runner logs + skips.
		// Do NOT log the raw bytes — may be large or sensitive.
		// Log JUST the parse-error string + that we're skipping.
		logger.Warn("send-notification: parse failed; skipping",
			"category", "NOTIFICATION",
			"sub_category", "CONSUMER",
			"err", err,
		)
		return fmt.Errorf("send-notification: parse: %w", err)
	}

	// Delegate to the application-layer handler. From here on, the
	// transport layer has no further responsibilities — validation
	// failures + per-user dispatch errors are handled + logged
	// inside the chain.
	c.handler.Handle(ctx, &data)
	return nil
}

// Compile-time assertion: Consumer satisfies the framework contract.
var _ port.TopicHandler = (*Consumer)(nil)
