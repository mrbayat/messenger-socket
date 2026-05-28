// Package userdeviceschanged is the Kafka consumer for the
// user.devices.changed topic — an EPHEMERAL realtime nudge fanned
// out to every connected session of a user (the UserPersonal room)
// whenever the user's registered device list changed (device
// added, renamed, or removed).
//
// EPHEMERAL semantics — load-bearing:
//
//   - NO device-event substrate involvement. No EventDispatcher
//     call, no device_seq, no Kafka publish to device-event-store,
//     no Cassandra row, no SYNCING-state buffer interaction.
//   - NO DB read, NO Redis read. Consume → validate → emit. The
//     payload is intentionally empty — receivers refresh their
//     device list by calling GET_MY_DEVICES after the nudge.
//   - JUST port.Emitter.EmitToRoom to room.UserPersonal — the
//     project's thin io.to(room).emit equivalent.
//
// If a session is offline at delivery, Socket.IO drops the emit —
// the client will refresh on its next reconnect anyway. A missed
// nudge is not a missed event.
//
// Onion: depends only on application-layer ports (Emitter) and
// domain types (envelope, payload, room builder, event constants).
// Sarama types never reach this package — kafka.ConsumerRunner
// strips them before calling Handle.
package userdeviceschanged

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

// Handler implements port.TopicHandler for user.devices.changed.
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
func (*Handler) Topic() string { return messaging.TopicUserDevicesChanged }

// Handle decodes the envelope, validates UserID, and emits an
// ephemeral USER_DEVICES_CHANGED socket frame to the user's
// UserPersonal room (every session of the user receives it).
//
// Failure policy (matches kafka.ConsumerRunner contract):
//   - Returning an error → runner logs to stderr + marks the
//     offset (skip). Used for malformed envelopes and emit
//     failures.
//   - Panic → runner's safeHandle recovers + skips the message;
//     the consumer-group session survives.
//
// Offline sessions are NOT failures: EmitToRoom on an empty room
// is a Socket.IO no-op (returns nil); the handler returns nil.
// Refresh happens naturally on the next reconnect.
//
// Single-action topic — no action-discriminator switch (follows
// the userpresence handler convention; the action constant exists
// in messaging.ActionUserDevicesChanged for symmetry only).
func (h *Handler) Handle(ctx context.Context, value []byte) error {
	envelope, err := messaging.DecodeEnvelope[messaging.UserDevicesChangedEventData](value)
	if err != nil {
		// Malformed JSON. Surface to the runner (which logs + marks
		// the offset). Do NOT log the raw bytes — could be large or
		// hostile.
		return fmt.Errorf("user.devices.changed: decode envelope: %w", err)
	}
	logger.Info("user.devices.changed: event consumed",
		"category", "KAFKA_CONSUMER", "sub_category", "USER_DEVICES_CHANGED",
		"envelope_id", envelope.ID)

	if envelope.Data.UserID == "" {
		// Well-formed envelope, content-invalid payload. Without a
		// userId there is no UserPersonal room to fan out to.
		logger.Warn("user.devices.changed: invalid payload (missing userId); skipping",
			"category", "KAFKA_CONSUMER", "sub_category", "USER_DEVICES_CHANGED",
			"envelope_id", envelope.ID)
		return errors.New("user.devices.changed: missing userId")
	}

	userID := envelope.Data.UserID
	// Target the user's all-sessions UserPersonal room — every
	// connected device of the user receives the nudge. NOT
	// room.UserDevice (specific device) and NOT
	// deviceevent.DeviceRoom (substrate's slimmer per-device room).
	target := room.UserPersonal(userID)

	// Minimal payload — empty data block under the standard
	// {event, status, data} envelope. response.SuccessEmpty is the
	// canonical builder for this shape (also used by HEARTBEAT_ACK).
	// Receivers refresh by calling GET_MY_DEVICES; this is a
	// trigger, not a data transfer.
	payload := response.SuccessEmpty(event.UserDevicesChanged)

	if err := h.emit.EmitToRoom(ctx, target, payload); err != nil {
		// Emit-layer failure (Socket.IO adapter broken, Redis
		// adapter unavailable, etc.). NOT a same-class failure as
		// "no sessions in room" — that path returns nil. Surface to
		// the runner (log + skip); the next producer-emitted nudge
		// retries naturally.
		logger.Error("user.devices.changed: socket emit failed",
			"category", "KAFKA_CONSUMER", "sub_category", "USER_DEVICES_CHANGED",
			"user_id", userID, "room", target, "err", err)
		return fmt.Errorf("user.devices.changed: emit to %s: %w", target, err)
	}

	logger.Info("user.devices.changed: socket event emitted",
		"category", "KAFKA_CONSUMER", "sub_category", "USER_DEVICES_CHANGED",
		"user_id", userID, "event", event.UserDevicesChanged)
	return nil
}

// Compile-time assertion: Handler satisfies the framework contract.
var _ port.TopicHandler = (*Handler)(nil)
