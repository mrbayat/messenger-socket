// Package keybundleopklow is the Kafka consumer for the
// key_bundle.opk.low topic — an EPHEMERAL realtime nudge to a
// specific device whose one-time-prekey inventory has dropped below
// the replenishment threshold.
//
// EPHEMERAL semantics — load-bearing:
//
//   - NO device-event substrate involvement. The handler does NOT
//     call eventdispatcher.Service, does NOT allocate a device_seq
//     via devicesequence, does NOT publish to the device-event-store
//     persistence pipeline, does NOT interact with the
//     devicesyncsession SYNCING buffer. None of that.
//   - NO Cassandra write. NO device_event row. NO replay-pipeline
//     entry.
//   - JUST port.Emitter.EmitToRoom — the project's thin
//     io.to(room).emit equivalent.
//
// If the target device is offline, the emit is a Socket.IO no-op —
// that IS the intended behavior. The device's next consume cycle
// re-triggers the producer; a missed nudge is not a missed event.
//
// Onion: depends only on application-layer ports (Emitter) and
// domain types (envelope, payload, room builder, event constants).
// Sarama types never reach this package — kafka.ConsumerRunner
// strips them before calling Handle.
package keybundleopklow

import (
	"context"
	"errors"
	"fmt"

	"socket-gateway-service/internal/application/port"
	"socket-gateway-service/internal/application/response"
	"socket-gateway-service/internal/domain/chat/room"
	"socket-gateway-service/internal/domain/event"
	"socket-gateway-service/internal/domain/messaging"
	"socket-gateway-service/pkg/logger"
)

// Handler implements port.TopicHandler for key_bundle.opk.low.
// Stateless beyond its injected Emitter; shared across the
// consumer-group session.
type Handler struct {
	emit port.Emitter
}

// NewHandler wires the handler from its single dependency.
func NewHandler(emit port.Emitter) *Handler {
	return &Handler{emit: emit}
}

// Topic returns the Kafka topic this handler consumes.
func (*Handler) Topic() string { return messaging.TopicKeyBundleOPKLow }

// nudgeData is the minimal socket payload — a trigger, not a data
// transfer. The string sentinel "LOW" leaves room for future
// granularity ("CRITICAL", "EXHAUSTED") without breaking the
// existing wire field's type. The actual remaining-count is
// intentionally NOT carried in this phase.
type nudgeData struct {
	Remaining string `json:"remaining"`
}

// Handle decodes the envelope, validates the payload, and emits an
// ephemeral DEVICE_OPK_LOW socket frame to the target device's
// UserDevice room.
//
// Failure policy (matches the kafka.ConsumerRunner contract):
//   - Returning an error → runner logs to stderr + marks the offset
//     (skip). Used for malformed envelopes and emit failures.
//   - Panic → runner's safeHandle recovers + skips the message;
//     the consumer-group session survives.
//
// Offline device is NOT a failure: EmitToRoom on an empty room is
// a Socket.IO no-op (returns nil); the handler returns nil. The
// nudge is dropped and the next consume cycle re-triggers the
// producer.
func (h *Handler) Handle(ctx context.Context, value []byte) error {
	envelope, err := messaging.DecodeEnvelope[messaging.LowOPKEventData](value)
	if err != nil {
		// Malformed JSON. Surface to the runner (which logs +
		// marks the offset). Do not log the raw bytes — could be
		// large or hostile.
		return fmt.Errorf("key_bundle.opk.low: decode envelope: %w", err)
	}
	logger.Info("key_bundle.opk.low: event received",
		"category", "KAFKA_CONSUMER", "sub_category", "OPK_LOW",
		"envelope_id", envelope.ID)

	if envelope.Data.UserID == "" || envelope.Data.DeviceID == "" {
		// Well-formed envelope, content-invalid payload. Log warn
		// + propagate as a skip signal to the runner. Without
		// userId/deviceId there is no room to emit to.
		logger.Warn("key_bundle.opk.low: malformed payload (missing userId or deviceId); skipping",
			"category", "KAFKA_CONSUMER", "sub_category", "OPK_LOW",
			"envelope_id", envelope.ID)
		return errors.New("key_bundle.opk.low: missing userId or deviceId")
	}

	userID := envelope.Data.UserID
	deviceID := envelope.Data.DeviceID

	logger.Info("key_bundle.opk.low: device targeted",
		"category", "KAFKA_CONSUMER", "sub_category", "OPK_LOW",
		"user_id", userID, "device_id", deviceID)

	// Target the SPECIFIC device's room. room.UserDevice — NOT
	// room.UserPersonal (which fans to every device of the user)
	// and NOT deviceevent.DeviceRoom (which would alias the
	// device-event substrate's persistent channel).
	target := room.UserDevice(userID, deviceID)
	payload := response.Success(event.DeviceOPKLow, nudgeData{Remaining: "LOW"})

	if err := h.emit.EmitToRoom(ctx, target, payload); err != nil {
		// Emit-layer failure (Socket.IO adapter broken, Redis
		// adapter unavailable, etc.). NOT a same-class failure
		// as "device offline" — that path returns nil from
		// EmitToRoom. Surface to the runner (log + skip); the
		// next producer-emitted nudge retries naturally.
		logger.Error("key_bundle.opk.low: socket emit failed",
			"category", "KAFKA_CONSUMER", "sub_category", "OPK_LOW",
			"user_id", userID, "device_id", deviceID,
			"room", target, "err", err)
		return fmt.Errorf("key_bundle.opk.low: emit to %s: %w", target, err)
	}

	logger.Info("key_bundle.opk.low: socket event emitted",
		"category", "KAFKA_CONSUMER", "sub_category", "OPK_LOW",
		"user_id", userID, "device_id", deviceID,
		"event", event.DeviceOPKLow)
	return nil
}
