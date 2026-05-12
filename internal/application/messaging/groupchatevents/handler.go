// Package groupchatevents is the application-layer handler for the
// group-chat-events Kafka topic. One topic, three action variants:
//
//   - messages_deleted    → parse-only stub; realtime sync deferred
//   - group_cleared       → single-user emit (group:message:clear)
//   - message_fully_read  → sender emit  (group:message:fully:seen),
//                           with a groupId → chatId vocabulary rename
//                           matching the conversation_updated pattern
//
// The recipient for message_fully_read is the SENDER of the
// original message, not the readers — read-receipt model: when
// the message is fully read by the group, the sender's client
// updates its UI from "delivered" to "seen by all."
//
// Onion: depends only on the Emitter port and domain types.
package groupchatevents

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

// Handler implements port.TopicHandler for the group-chat-events
// topic.
type Handler struct {
	emit port.Emitter
}

// NewHandler wires the handler from its single dependency.
func NewHandler(emit port.Emitter) *Handler {
	return &Handler{emit: emit}
}

// Topic returns the Kafka topic this handler consumes.
func (*Handler) Topic() string { return messaging.TopicGroupChatEvents }

// Group returns the consumer-group id under which this handler runs.
func (*Handler) Group() string { return messaging.GroupGroupChatSocket }

// Handle decodes the envelope and dispatches by action.
//
// TODO: implement offline undelivered realtime synchronization for
// group chat events. Currently events to users with no active
// socket connection are dropped — the broadcast reaches an empty
// room and the message is effectively lost for that recipient. A
// future phase will coordinate with the cross-consumer offline-sync
// utility (see the matching TODOs in user-contacts-updated,
// user-blocking-events, user-account-settings-updated,
// direct-chat-events, and conversation_updated). This consumer-
// level TODO covers all three actions on this topic; per-action
// TODOs are reserved for action-specific deferred work (see
// handleGroupMessagesDeleted).
func (h *Handler) Handle(ctx context.Context, value []byte) error {
	raw, err := messaging.DecodeEnvelope[json.RawMessage](value)
	if err != nil {
		return fmt.Errorf("group-chat-events: decode envelope: %w", err)
	}

	switch raw.Action {
	case messaging.ActionGroupMessagesDeleted:
		return h.handleGroupMessagesDeleted(ctx, raw.Data)
	case messaging.ActionGroupCleared:
		return h.handleGroupCleared(ctx, raw.Data)
	case messaging.ActionMessageFullyRead:
		return h.handleMessageFullyRead(ctx, raw.Data)
	default:
		return fmt.Errorf("group-chat-events: unknown action %q", raw.Action)
	}
}

// handleGroupMessagesDeleted decodes the messages_deleted payload
// for wire-contract validation and returns nil. This is a
// parse-only stub in this phase — the realtime fan-out is
// deferred. Decoding now (rather than just returning nil
// unconditionally) means a producer-side schema bug surfaces here
// loudly instead of landing as a silent zero-valued struct when the
// future implementation goes in.
//
// TODO: implement realtime group deleted messages synchronization
// and undelivered propagation. Future phase: fan-out to every user
// in p.UserIDs via room.UserPersonal + h.emit.EmitToRooms in one
// batch broadcast — directly mirror the direct-chat-events
// handler's messages_deleted shape (pre-sized rooms slice,
// defensive empty-ID skip, single EmitToRooms call). Define the
// outbound event struct (stripping userIds), the event-name
// constant in domain/event, and remove this TODO once shipped.
func (h *Handler) handleGroupMessagesDeleted(_ context.Context, data json.RawMessage) error {
	var p messaging.GroupMessagesDeletedData
	if err := json.Unmarshal(data, &p); err != nil {
		return fmt.Errorf("group-chat-events: decode messages_deleted: %w", err)
	}
	_ = p
	return nil
}

// handleGroupCleared emits EventGroupMessageClear to the user who
// cleared the chat. Single-room target — through EmitToRooms with
// a one-element slice, consistent with every other realtime
// fan-out site. The outbound payload omits userId (routing
// metadata).
func (h *Handler) handleGroupCleared(ctx context.Context, data json.RawMessage) error {
	var p messaging.GroupClearedData
	if err := json.Unmarshal(data, &p); err != nil {
		return fmt.Errorf("group-chat-events: decode group_cleared: %w", err)
	}
	if p.UserID == "" || p.GroupID == "" {
		return errors.New("group-chat-events: missing userId or groupId in group_cleared")
	}
	target := room.UserPersonal(p.UserID)
	out := messaging.GroupMessageClearEvent{
		GroupID:             p.GroupID,
		ConversationDeleted: p.ConversationDeleted,
	}
	return h.emit.EmitToRooms(ctx, []string{target}, response.Success(event.GroupMessageClear, out))
}

// handleMessageFullyRead emits EventGroupMessageFullySeen to the
// SENDER of the original message (NOT the readers). The recipient
// is the sender because read-receipt UI lives on the sender's
// client — when "fully read" arrives, their indicator switches
// from "delivered" to "seen by all."
//
// Outbound applies the groupId → chatId vocabulary rename:
// producer says "group", client API says "chat", gateway bridges
// at the assignment site (one struct-field copy, no abstraction).
// Same justified exception used by conversation_updated.
func (h *Handler) handleMessageFullyRead(ctx context.Context, data json.RawMessage) error {
	var p messaging.MessageFullyReadData
	if err := json.Unmarshal(data, &p); err != nil {
		return fmt.Errorf("group-chat-events: decode message_fully_read: %w", err)
	}
	if p.SenderID == "" || p.MessageID == "" || p.GroupID == "" {
		return errors.New("group-chat-events: missing senderId, messageId, or groupId in message_fully_read")
	}
	target := room.UserPersonal(p.SenderID)
	out := messaging.GroupMessageFullySeenEvent{
		MessageID: p.MessageID,
		ChatID:    p.GroupID, // vocabulary rename: groupId on the wire becomes chatId on the client
	}
	return h.emit.EmitToRooms(ctx, []string{target}, response.Success(event.GroupMessageFullySeen, out))
}
