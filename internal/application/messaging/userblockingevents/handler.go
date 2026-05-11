// Package userblockingevents is the application-layer handler for
// the user-blocking-events Kafka topic. One topic, two action
// variants (UserBlocked, UserUnblocked) — the handler decodes the
// envelope, dispatches on the action field, and pushes the matching
// socket event to the affected user's personal room.
//
// Onion: depends only on application-layer ports (Emitter) and
// domain types (envelope, payloads, room builder, event constants).
// Sarama types never reach this package — the framework's
// ConsumerRunner already strips them before calling Handle.
package userblockingevents

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/matfa/api-gateway-websocket/internal/application/port"
	"github.com/matfa/api-gateway-websocket/internal/application/response"
	"github.com/matfa/api-gateway-websocket/internal/domain/chat/room"
	"github.com/matfa/api-gateway-websocket/internal/domain/event"
	"github.com/matfa/api-gateway-websocket/internal/domain/messaging"
)

// Handler implements port.TopicHandler for the user-blocking-events
// topic. Stateless beyond its injected Emitter; constructed once and
// reused across the consumer-group session.
type Handler struct {
	emit port.Emitter
}

// NewHandler wires the handler from its single dependency.
func NewHandler(emit port.Emitter) *Handler {
	return &Handler{emit: emit}
}

// Topic returns the Kafka topic this handler consumes.
func (*Handler) Topic() string { return messaging.TopicUserBlockingEvents }

// Group returns the consumer-group id under which this handler runs.
func (*Handler) Group() string { return messaging.GroupUserBlockingSocket }

// Handle decodes the envelope, peeks at Action, and routes to the
// correct sub-handler.
//
// Decode strategy (Strategy A): two-pass. First pass decodes the
// envelope with json.RawMessage as the Data placeholder so we can
// read Action without committing to a concrete data type. Second
// pass (inside the action sub-handler) unmarshals the RawMessage
// into the variant's concrete struct. Future block-related actions
// slot in as new case arms with zero framework change. Cost: one
// extra json.RawMessage allocation per message — negligible.
//
// TODO: persist undelivered block/unblock synchronization events.
// When the target user has no active socket connection, the event
// reaches an empty room and is effectively dropped. A future phase
// will persist the payload (per-user Redis key with a TTL) and
// replay on the next CHAT_JOIN-equivalent connect event — same
// pattern as the contacts-undelivered TODO. Handler-local; the
// consumer framework does not need to change.
func (h *Handler) Handle(ctx context.Context, value []byte) error {
	raw, err := messaging.DecodeEnvelope[json.RawMessage](value)

	if err != nil {
		return fmt.Errorf("user-blocking-events: decode envelope: %w", err)
	}

	switch raw.Action {
	case messaging.ActionUserBlocked:
		return h.handleBlocked(ctx, raw.Data)
	case messaging.ActionUserUnblocked:
		return h.handleUnblocked(ctx, raw.Data)
	default:
		return fmt.Errorf("user-blocking-events: unknown action %q", raw.Action)
	}
}

// handleBlocked decodes a UserBlocked variant and emits USER_BLOCKED
// to the blocked user's personal room. blockedId is the receiver —
// the blocker initiated the action and already updated their own UI
// via the originating request.
func (h *Handler) handleBlocked(ctx context.Context, data json.RawMessage) error {
	var payload messaging.UserBlockedData
	if err := json.Unmarshal(data, &payload); err != nil {
		return fmt.Errorf("user-blocking-events: decode UserBlocked data: %w", err)
	}

	if payload.BlockedID == "" {
		return errors.New("user-blocking-events: missing blockedId in UserBlocked payload")
	}
	target := room.UserPersonal(payload.BlockedID)
	return h.emit.EmitToRooms(ctx, []string{target}, response.Success(event.UserBlocked, payload))
}

// handleUnblocked is the mirror of handleBlocked for the
// UserUnblocked action. Same routing target (blockedId), same
// single-room fan-out path.
func (h *Handler) handleUnblocked(ctx context.Context, data json.RawMessage) error {
	var payload messaging.UserUnblockedData
	if err := json.Unmarshal(data, &payload); err != nil {
		return fmt.Errorf("user-blocking-events: decode UserUnblocked data: %w", err)
	}
	if payload.BlockedID == "" {
		return errors.New("user-blocking-events: missing blockedId in UserUnblocked payload")
	}
	target := room.UserPersonal(payload.BlockedID)
	return h.emit.EmitToRooms(ctx, []string{target}, response.Success(event.UserUnblocked, payload))
}
