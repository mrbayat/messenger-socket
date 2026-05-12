// Package directchatevents is the application-layer handler for
// the direct-chat-events Kafka topic. One topic, two action
// variants:
//
//   - chat_deleted     → single-user emit (DIRECT_MESSAGE_CLEAR_CHAT)
//   - messages_deleted → bulk fan-out (DIRECT_MESSAGE_DELETED) over
//                        the recipient list carried in the payload
//
// The fan-out path is structurally identical to the account-settings
// consumer's handleProfilePictureUpdated — pre-sized rooms slice,
// one EmitToRooms call, empty-list short-circuit — except the
// recipient list comes from the message itself rather than from a
// GetContacts service call. Simpler in fact: no service dependency
// for routing.
//
// Onion: depends only on application-layer ports (Emitter) and
// domain types (envelope, payloads, room builder, event constants).
// Sarama types never reach this package — the framework's
// ConsumerRunner strips them.
package directchatevents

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

// Handler implements port.TopicHandler for the direct-chat-events
// topic. Stateless beyond its injected Emitter.
type Handler struct {
	emit port.Emitter
}

// NewHandler wires the handler from its single dependency.
func NewHandler(emit port.Emitter) *Handler {
	return &Handler{emit: emit}
}

// Topic returns the Kafka topic this handler consumes.
func (*Handler) Topic() string { return messaging.TopicDirectChatEvents }

// Group returns the consumer-group id under which this handler runs.
func (*Handler) Group() string { return messaging.GroupDirectChatSocket }

// Handle decodes the envelope, peeks Action, and dispatches to the
// matching sub-handler. Unknown actions return an error.
func (h *Handler) Handle(ctx context.Context, value []byte) error {
	raw, err := messaging.DecodeEnvelope[json.RawMessage](value)
	if err != nil {
		return fmt.Errorf("direct-chat-events: decode envelope: %w", err)
	}

	switch raw.Action {
	case messaging.ActionChatDeleted:
		return h.handleChatDeleted(ctx, raw.Data)
	case messaging.ActionMessagesDeleted:
		return h.handleMessagesDeleted(ctx, raw.Data)
	default:
		return fmt.Errorf("direct-chat-events: unknown action %q", raw.Action)
	}
}

// handleChatDeleted emits DIRECT_MESSAGE_CLEAR_CHAT to the affected
// user's personal room. Single-room target — still goes through
// EmitToRooms with a one-element slice for consistency. The
// outbound payload omits userId (routing metadata).
func (h *Handler) handleChatDeleted(ctx context.Context, data json.RawMessage) error {
	var p messaging.ChatDeletedData
	if err := json.Unmarshal(data, &p); err != nil {
		return fmt.Errorf("direct-chat-events: decode chat_deleted: %w", err)
	}
	if p.UserID == "" || p.ChatID == "" {
		return errors.New("direct-chat-events: missing userId or chatId in chat_deleted")
	}
	target := room.UserPersonal(p.UserID)
	out := messaging.DirectMessageClearChatEvent{
		ChatID:              p.ChatID,
		ConversationDeleted: p.ConversationDeleted,
	}
	return h.emit.EmitToRooms(ctx, []string{target}, response.Success(event.DirectMessageClearChat, out))
}

// handleMessagesDeleted resolves the recipient list directly from
// the payload and fans the deletion event out to all of their
// personal rooms in ONE batch broadcast. The outbound payload omits
// userIds (routing metadata).
//
// TODO: persist undelivered direct message deletion synchronization
// events. When a recipient has no active socket connection, the
// deletion reaches an empty room and is effectively dropped for
// them. A future phase will persist the payload (per-user Redis
// key with a TTL) and replay on the next CHAT_JOIN-equivalent
// connect event — same pattern as the other consumers' undelivered
// TODOs. This is the highest-impact location for that work because
// multi-device convergence on deletion is especially user-visible.
func (h *Handler) handleMessagesDeleted(ctx context.Context, data json.RawMessage) error {
	var p messaging.MessagesDeletedData
	if err := json.Unmarshal(data, &p); err != nil {
		return fmt.Errorf("direct-chat-events: decode messages_deleted: %w", err)
	}
	if p.ChatID == "" {
		return errors.New("direct-chat-events: missing chatId in messages_deleted")
	}

	if len(p.UserIDs) == 0 {
		// No recipients → no rooms → nothing to broadcast. Not an
		// error: a deletion with no recipients (e.g., a user
		// clearing their own messages while alone in a chat with
		// no other devices) is valid.
		return nil
	}

	// Pre-size to avoid allocator-growth churn on long recipient
	// lists. Some entries may be skipped (empty strings) so the
	// final length may be less than cap — pre-sizing for the
	// upper bound is still the right call.
	rooms := make([]string, 0, len(p.UserIDs))
	for _, uid := range p.UserIDs {
		if uid == "" {
			// Defensive: an empty userId would build "user:room:"
			// — an invalid target that silently broadcasts to
			// nothing in particular. Skip.
			continue
		}
		rooms = append(rooms, room.UserPersonal(uid))
	}
	if len(rooms) == 0 {
		// Every userId was empty — no real targets remain.
		return nil
	}

	out := messaging.DirectMessageDeletedEvent{
		MessageIDs: p.MessageIDs,
		ChatID:     p.ChatID,
		Scope:      p.Scope,
	}

	// Single batch broadcast — Emitter.EmitToRooms marshals once
	// and the Socket.IO adapter unions the rooms into one Redis
	// PUBLISH. Per-user emit loop is forbidden.
	return h.emit.EmitToRooms(ctx, rooms, response.Success(event.DirectMessageDeleted, out))
}
