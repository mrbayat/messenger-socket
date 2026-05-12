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
	usergroupssvc "github.com/matfa/api-gateway-websocket/internal/application/service/usergroups"
	"github.com/matfa/api-gateway-websocket/internal/domain/chat/room"
	"github.com/matfa/api-gateway-websocket/internal/domain/event"
	"github.com/matfa/api-gateway-websocket/internal/domain/messaging"
)

// Handler implements port.TopicHandler for the group-chat-events
// topic. userGroups is consulted only by the for_everyone branch of
// handleGroupMessagesDeleted — the other variants don't need
// membership resolution.
type Handler struct {
	emit       port.Emitter
	userGroups usergroupssvc.UserGroupsService
}

// NewHandler wires the handler from its dependencies.
func NewHandler(emit port.Emitter, userGroups usergroupssvc.UserGroupsService) *Handler {
	return &Handler{
		emit:       emit,
		userGroups: userGroups,
	}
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

// handleGroupMessagesDeleted dispatches by the payload's scope and
// fans the deletion event out via EmitToRooms in exactly one batch
// per logical broadcast.
//
//	scope == "for_me"        → single-user emit to userIds[0]'s personal room
//	scope == "for_everyone"  → resolve members via UserGroupsService,
//	                           batch-broadcast to every member's personal room
//
// Both branches share the same event name (event.GroupMessageDeleted)
// and outbound payload (messaging.GroupMessageDeletedEvent) — the
// scope field itself discriminates on the client. The userIds field
// is consulted ONLY in for_me (as the single target); for_everyone
// ignores it and trusts the membership service.
//
// TODO: persist undelivered group message deletion events for
// offline synchronization. When a target recipient has no active
// socket connection, the deletion is dropped for them. Future
// phase: queue/persist for delivery on next connect, consistent
// with the cross-consumer offline-sync TODO pattern.
func (h *Handler) handleGroupMessagesDeleted(ctx context.Context, data json.RawMessage) error {
	var p messaging.GroupMessagesDeletedData
	if err := json.Unmarshal(data, &p); err != nil {
		return fmt.Errorf("group-chat-events: decode messages_deleted: %w", err)
	}
	if p.GroupID == "" || len(p.MessageIDs) == 0 {
		return errors.New("group-chat-events: missing groupId or messageIds in messages_deleted")
	}

	out := messaging.GroupMessageDeletedEvent{
		GroupID:    p.GroupID,
		MessageIDs: p.MessageIDs,
		Scope:      p.Scope,
	}

	switch p.Scope {
	case messaging.ScopeForMe:
		return h.broadcastDeletedForMe(ctx, p, out)
	case messaging.ScopeForEveryone:
		return h.broadcastDeletedForEveryone(ctx, p, out)
	default:
		return fmt.Errorf("group-chat-events: unknown scope %q in messages_deleted", p.Scope)
	}
}

// broadcastDeletedForMe emits to a single user — the for_me scope's
// only target — via the established single-element-slice +
// EmitToRooms pattern.
func (h *Handler) broadcastDeletedForMe(
	ctx context.Context,
	p messaging.GroupMessagesDeletedData,
	out messaging.GroupMessageDeletedEvent,
) error {
	if len(p.UserIDs) == 0 || p.UserIDs[0] == "" {
		return errors.New("group-chat-events: for_me scope requires non-empty userIds[0]")
	}
	target := room.UserPersonal(p.UserIDs[0])
	return h.emit.EmitToRooms(ctx, []string{target}, response.Success(event.GroupMessageDeleted, out))
}

// broadcastDeletedForEveryone resolves the full group membership via
// UserGroupsService (Redis-first with gRPC fallback) and fans the
// deletion out to every member's personal room in ONE batch
// broadcast. The inbound userIds is intentionally ignored — for the
// for_everyone scope, the membership service is the authoritative
// recipient list; trusting the producer-supplied userIds here would
// risk silently missing devices on a stale list.
func (h *Handler) broadcastDeletedForEveryone(
	ctx context.Context,
	p messaging.GroupMessagesDeletedData,
	out messaging.GroupMessageDeletedEvent,
) error {
	members, err := h.userGroups.GetGroupMembers(ctx, p.GroupID)
	if err != nil {
		return fmt.Errorf("group-chat-events: get group members: %w", err)
	}
	if len(members) == 0 {
		// Empty group → no recipients → nothing to broadcast. Not
		// an error.
		return nil
	}

	rooms := make([]string, 0, len(members))
	for uid := range members {
		if uid == "" {
			// Defensive: an empty userId would build "user:room:"
			// — an invalid target. Skip.
			continue
		}
		rooms = append(rooms, room.UserPersonal(uid))
	}
	if len(rooms) == 0 {
		return nil
	}

	// Single batch broadcast — EmitToRooms marshals once and the
	// adapter unions all rooms into one Redis PUBLISH. Per-user
	// emit loop is forbidden by the codebase's broadcast rules.
	return h.emit.EmitToRooms(ctx, rooms, response.Success(event.GroupMessageDeleted, out))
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
