// Package deviceeventstorepublisher is the application-layer
// publisher for Phase 2 of the device-event substrate. It isolates
// Kafka-specific concerns (topic name, key encoding, JSON
// serialization) from the EventDispatcher — the dispatcher depends
// on this package's exported Service.Publish, never directly on
// port.KafkaPublisher.
//
// Why a dedicated wrapper rather than the dispatcher calling
// port.KafkaPublisher directly: the dispatcher's concerns are
// device-event semantics (per-device seq, per-device builders,
// per-device emit isolation). The publisher's concerns are
// persistence-pipeline plumbing (topic naming, JSON shape, key
// invariant). Mixing them obscures both. Separating them lets the
// substrate evolve persistence (DLQ, batching, alternative
// publishers) without churning the dispatcher.
//
// The topic + key convention is non-negotiable:
//
//   - Topic: messaging.TopicDeviceEventStore ("device-event-store").
//   - Key:   deviceID — guarantees Kafka partition affinity, which
//     is what gives the consumer ordered per-device processing.
//     ANY other key (userID, eventType, random) breaks per-device
//     ordering. The publisher enforces this contract.
package deviceeventstorepublisher

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"socket-gateway-service/internal/application/port"
	"socket-gateway-service/internal/domain/deviceeventstore"
	"socket-gateway-service/internal/domain/messaging"
	"socket-gateway-service/pkg/logger"
)

// Service publishes one device event to the device-event-store
// Kafka topic per call. Synchronous publish-confirmed semantics
// inherited from port.KafkaPublisher (kafka.SyncProducer wraps a
// Sarama SyncProducer with Idempotent + WaitForAll + Return.Successes
// — the strongest single-producer durability the project uses).
//
// The dispatcher calls Publish synchronously per device, BEFORE
// the socket emit. A non-nil return from Publish causes the
// dispatcher to skip the emit for THAT device (other devices
// proceed independently — per-device failure isolation owned by
// the dispatcher).
type Service struct {
	publisher port.KafkaPublisher
}

// NewService wires the publisher from its single dependency. The
// topic name + key convention are hardcoded here — they're part of
// this service's contract, not something callers can override.
func NewService(publisher port.KafkaPublisher) *Service {
	return &Service{publisher: publisher}
}

// Publish writes one device-event-store message to the topic.
// Returns nil on confirmed publish; non-nil on transport error,
// broker error, context cancellation, or serialization failure.
//
// The deviceID is enforced as the Kafka message key (not userID,
// not eventType, not anything else). The caller passes Message
// fully populated; this method JSON-encodes and publishes.
//
// CIPHERTEXT NEVER LOGGED. Logs carry the routing/identification
// fields (deviceID, deviceSeq, eventType) — the payload itself
// (which contains the E2EE ciphertext) is opaque to this layer
// and absent from every log line.
func (s *Service) Publish(ctx context.Context, msg deviceeventstore.Message) error {
	if msg.DeviceID == "" {
		// Defensive — the dispatcher's per-device loop should
		// never construct a Message without a deviceID. If it
		// does, fail fast rather than publish a message with an
		// empty key (which would round-robin across partitions
		// and break per-device ordering).
		return errors.New("device-event-store: deviceID is required")
	}

	payload, err := json.Marshal(msg)
	if err != nil {
		// Marshal failure on a flat struct of strings + one int64
		// is essentially impossible (would require a UTF-8 error
		// from a binary byte sequence in a string field — which
		// shouldn't be there). Still surface it explicitly rather
		// than swallow.
		return fmt.Errorf("device-event-store: marshal message: %w", err)
	}

	if err := s.publisher.Publish(
		ctx,
		messaging.TopicDeviceEventStore,
		msg.DeviceID, // CRITICAL: key = deviceID for partition affinity
		payload,
	); err != nil {
		// TODO(observability): increment a
		// "device_event_store_publish_failed" counter so chronic
		// outages are detectable. Per-device handling stays in the
		// dispatcher (skip emit for this device, continue with
		// others).
		logger.Error("device event store publish failed",
			"category", "KAFKA",
			"subCategory", "DEVICE_EVENT_STORE",
			"deviceId", msg.DeviceID,
			"deviceSeq", msg.DeviceSeq,
			"eventType", msg.EventType,
			"error", err.Error(),
		)
		return err
	}

	logger.Debug("device event store published",
		"category", "KAFKA",
		"subCategory", "DEVICE_EVENT_STORE",
		"deviceId", msg.DeviceID,
		"deviceSeq", msg.DeviceSeq,
		"eventType", msg.EventType,
		// payload NEVER logged (carries E2EE ciphertext)
	)
	return nil
}
