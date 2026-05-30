// Package usersessionslogoutrequested is the Kafka consumer for the
// user.sessions.logout_requested topic — an EPHEMERAL realtime
// nudge fanned out to ONE OR MORE SPECIFIC devices of a user,
// instructing each listed session to log out. Hybrid of the two
// reference ephemeral consumers:
//
//   - Per-device targeting (room.UserDevice) — same as
//     keybundleopklow.
//   - Multi-device fanout in one event — new shape; isolated
//     per-device failures.
//
// EPHEMERAL semantics — load-bearing:
//
//   - NO device-event substrate involvement (no EventDispatcher,
//     no device_seq, no Kafka publish to device-event-store, no
//     Cassandra row, no SYNCING-state buffer interaction). If a
//     logout were persisted + replayed, a freshly reconnecting
//     device could get logged out HOURS after the request — wrong
//     semantic for an immediate "log out NOW" signal.
//   - NO DB / NO Redis / NO gRPC. Just consume → validate →
//     emit. The producer is trusted to send valid device IDs.
//   - JUST port.Emitter.EmitToRoom per targeted device.
//
// PER-DEVICE FAILURE ISOLATION: each device's EmitToRoom error is
// caught inside the iteration; one device failing does NOT abort
// the remaining devices. The Go idiom: check err per-iteration +
// log + continue (no propagation up the loop). Returning the
// error from the loop on the first failure would partially log
// users out — exactly the bug this isolation prevents.
//
// Onion: depends only on application-layer ports (Emitter) and
// domain types (envelope, payload, room builder, event constants).
// Sarama types never reach this package — kafka.ConsumerRunner
// strips them before calling Handle.
package usersessionslogoutrequested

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

// Handler implements port.TopicHandler for
// user.sessions.logout_requested. Stateless beyond its injected
// Emitter; shared across the consumer-group session.
type Handler struct {
	emit port.Emitter
}

// NewHandler wires the handler from its single dependency.
func NewHandler(emit port.Emitter) *Handler {
	return &Handler{emit: emit}
}

// Topic returns the Kafka topic this handler consumes.
func (*Handler) Topic() string { return messaging.TopicUserSessionsLogoutRequested }

// Handle decodes the envelope, validates the payload, and emits a
// SESSION_LOGOUT socket frame to each targeted device's
// UserDevice room.
//
// Failure policy:
//   - Returning an error → kafka.ConsumerRunner logs to stderr +
//     marks the offset (skip). Used for malformed envelopes and
//     content-invalid payloads.
//   - Panic → runner's safeHandle recovers + skips the message;
//     the consumer-group session survives.
//   - Per-device EmitToRoom failure → log ERROR + CONTINUE to the
//     next device. Do NOT propagate (would abort the fanout and
//     partially log users out).
//   - After the loop completes → return nil. The per-device errors
//     are already logged; a top-level return-err would just add a
//     redundant runner-side log.
//
// Single-action topic — no action-discriminator switch (follows
// the project convention; the action constant exists in
// messaging.ActionUserSessionsLogoutRequested for symmetry only).
func (h *Handler) Handle(ctx context.Context, value []byte) error {
	envelope, err := messaging.DecodeEnvelope[messaging.UserSessionsLogoutRequestedEventData](value)
	if err != nil {
		return fmt.Errorf("user.sessions.logout_requested: decode envelope: %w", err)
	}

	if err := validate(envelope.Data); err != nil {
		// Well-formed envelope, content-invalid payload. Log + skip
		// (raw payload deliberately NOT logged — could be large or
		// sensitive).
		logger.Warn("user.sessions.logout_requested: invalid payload; skipping",
			"category", "KAFKA_CONSUMER", "sub_category", "SESSION_LOGOUT",
			"envelope_id", envelope.ID,
			"err", err)
		return fmt.Errorf("user.sessions.logout_requested: %w", err)
	}

	userID := envelope.Data.UserID
	devices := envelope.Data.Devices

	logger.Info("user.sessions.logout_requested: event consumed",
		"category", "KAFKA_CONSUMER", "sub_category", "SESSION_LOGOUT",
		"envelope_id", envelope.ID,
		"user_id", userID,
		"device_count", len(devices),
	)

	// Same payload for every targeted device. Built once outside the
	// loop — the canonical {event, status, data} envelope produced
	// by response.SuccessEmpty (also used by HEARTBEAT_ACK /
	// USER_DEVICES_CHANGED). Wire data is {} — the event is a
	// trigger, not a data transfer.
	payload := response.SuccessEmpty(event.SessionLogout)

	// PER-DEVICE FANOUT — failure isolation lives INSIDE the
	// iteration. One device's EmitToRoom error logs + continues;
	// the loop never aborts early because one device is broken.
	// Tracking the per-device outcomes is observability-only; the
	// next producer-emitted nudge retries naturally (advisory +
	// idempotent — duplicate logout signals are harmless).
	for _, deviceID := range devices {
		target := room.UserDevice(userID, deviceID)
		if err := h.emit.EmitToRoom(ctx, target, payload); err != nil {
			// Emit-layer failure for THIS device (Socket.IO adapter
			// broken on this room, Redis adapter unavailable, etc.).
			// device_id IS logged here — ops needs to know WHICH
			// device emit failed for triage.
			logger.Error("user.sessions.logout_requested: socket emit failed for device; continuing fanout",
				"category", "KAFKA_CONSUMER", "sub_category", "SESSION_LOGOUT",
				"user_id", userID,
				"device_id", deviceID,
				"room", target,
				"err", err,
			)
			continue
		}
	}

	logger.Info("user.sessions.logout_requested: fanout complete",
		"category", "KAFKA_CONSUMER", "sub_category", "SESSION_LOGOUT",
		"user_id", userID,
		"device_count", len(devices),
		"event", event.SessionLogout,
	)
	return nil
}

// validate enforces the four payload invariants the handler
// requires before fanning out:
//
//   - UserID present + non-empty.
//   - Devices present + at least one entry.
//   - Every Devices entry present + non-empty.
//
// All-or-nothing: a single bad entry rejects the whole event
// (skip-wholesale rather than skip-bad-entry). If partial-tolerance
// becomes required later, change the loop here to filter + emit on
// the survivors; the contract change is local to this function.
func validate(d messaging.UserSessionsLogoutRequestedEventData) error {
	if d.UserID == "" {
		return errors.New("missing userId")
	}
	if len(d.Devices) == 0 {
		return errors.New("missing or empty devices array")
	}
	for i, deviceID := range d.Devices {
		if deviceID == "" {
			return fmt.Errorf("devices[%d] is empty", i)
		}
	}
	return nil
}

// Compile-time assertion: Handler satisfies the framework contract.
var _ port.TopicHandler = (*Handler)(nil)
