// Package devicecheckpointpublisher is the application-layer
// publisher for the device-check-point Kafka topic. It isolates
// Kafka-specific concerns (topic name, key encoding, JSON
// serialization) from the checkpoint orchestrator — the
// orchestrator depends on this package's Service.Publish, never
// directly on port.KafkaPublisher.
//
// Structural sibling of deviceeventstorepublisher — same shape,
// different topic + message type.
//
// The topic + key convention is non-negotiable:
//
//   - Topic: messaging.TopicDeviceCheckPoint ("device-check-point").
//   - Key:   deviceID — guarantees Kafka partition affinity so
//     consumers see an ordered per-device checkpoint stream.
//     ANY other key (userID, random) breaks that affinity. The
//     publisher enforces this contract.
package devicecheckpointpublisher

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"

	"socket-gateway-service/internal/application/port"
	"socket-gateway-service/internal/domain/devicecheckpoint"
	"socket-gateway-service/internal/domain/messaging"
)

// Service publishes one device-checkpoint message to the
// device-check-point Kafka topic per call. Synchronous
// publish-confirmed semantics inherited from port.KafkaPublisher
// (kafka.SyncProducer wraps a Sarama SyncProducer with Idempotent +
// WaitForAll + Return.Successes).
type Service struct {
	publisher port.KafkaPublisher
}

// NewService wires the publisher from its single dependency. The
// topic name + key convention are hardcoded here — they're part of
// this service's contract, not something callers can override.
func NewService(publisher port.KafkaPublisher) *Service {
	return &Service{publisher: publisher}
}

// Publish writes one device-check-point message to the topic.
// Returns nil on confirmed publish; non-nil on transport error,
// broker error, context cancellation, or serialization failure.
//
// The deviceID is enforced as the Kafka message key (not userID,
// not anything else). The caller passes Message fully populated;
// this method JSON-encodes and publishes.
func (s *Service) Publish(ctx context.Context, msg devicecheckpoint.Message) error {
	if msg.DeviceID == "" {
		// Defensive — fail fast rather than publish with an empty
		// key (which would round-robin across partitions and break
		// per-device ordering).
		return errors.New("device-check-point: deviceID is required")
	}

	payload, err := json.Marshal(msg)
	if err != nil {
		return fmt.Errorf("device-check-point: marshal message: %w", err)
	}

	if err := s.publisher.Publish(
		ctx,
		messaging.TopicDeviceCheckPoint,
		msg.DeviceID, // CRITICAL: key = deviceID for partition affinity
		payload,
	); err != nil {
		slog.Error("device check point publish failed",
			"category", "KAFKA",
			"subCategory", "DEVICE_CHECK_POINT",
			"deviceId", msg.DeviceID,
			"lastDeviceSeq", msg.LastDeviceSeq,
			"error", err.Error(),
		)
		return err
	}

	slog.Debug("device check point published",
		"category", "KAFKA",
		"subCategory", "DEVICE_CHECK_POINT",
		"deviceId", msg.DeviceID,
		"lastDeviceSeq", msg.LastDeviceSeq,
	)
	return nil
}
