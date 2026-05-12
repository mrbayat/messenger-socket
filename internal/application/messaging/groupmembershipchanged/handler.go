// Package groupmembershipchanged is the application-layer handler
// for the group-membership-changed Kafka topic. One topic, four
// action variants — all share the inbound shape
// (GroupMembershipChangedData), so the data decode happens once
// outside the switch (the account-settings consumer's pattern).
//
//   - membership_removed → per-user (self-remove) + group-room (user-remove)
//   - membership_leaved  → per-user (self-leave)  + group-room (user-leave)
//   - membership_added   → per-user (add-member)  only
//   - membership_created → per-user (membership-created) only
//
// The two dual-target cases each issue EXACTLY TWO BroadcastToRooms
// calls — one per logical broadcast — because the per-user and
// group-room events have different names and different payload
// shapes and cannot be merged.
//
// Onion: depends only on the Emitter port and domain types
// (envelope, payload, both room builders, event constants).
package groupmembershipchanged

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

// Handler implements port.TopicHandler for the
// group-membership-changed topic.
type Handler struct {
	emit port.Emitter
}

// NewHandler wires the handler from its single dependency.
func NewHandler(emit port.Emitter) *Handler {
	return &Handler{emit: emit}
}

// Topic returns the Kafka topic this handler consumes.
func (*Handler) Topic() string { return messaging.TopicGroupMembershipChanged }

// Group returns the consumer-group id under which this handler runs.
func (*Handler) Group() string { return messaging.GroupGroupMembershipSocket }

// Handle decodes the envelope, the (shared) data block, validates,
// and dispatches by action. Unknown actions return an error.
func (h *Handler) Handle(ctx context.Context, value []byte) error {
	raw, err := messaging.DecodeEnvelope[json.RawMessage](value)
	if err != nil {
		return fmt.Errorf("group-membership-changed: decode envelope: %w", err)
	}

	var data messaging.GroupMembershipChangedData
	if err := json.Unmarshal(raw.Data, &data); err != nil {
		return fmt.Errorf("group-membership-changed: decode data: %w", err)
	}
	if data.GroupID == "" {
		return errors.New("group-membership-changed: missing groupId")
	}

	switch raw.Action {
	case messaging.ActionMembershipRemoved:
		return h.handleMembershipRemoved(ctx, data)
	case messaging.ActionMembershipLeaved:
		return h.handleMembershipLeaved(ctx, data)
	case messaging.ActionMembershipAdded:
		return h.handleMembershipAdded(ctx, data)
	case messaging.ActionMembershipCreated:
		return h.handleMembershipCreated(ctx, data)
	default:
		return fmt.Errorf("group-membership-changed: unknown action %q", raw.Action)
	}
}

// handleMembershipRemoved is a dual-target action: per-user
// self-remove, then group-room user-remove. Per-user first
// (affected users learn before the group is informed about them);
// fail-fast if the per-user emit errors (otherwise the group
// learns "X was removed" while X is still waiting for the
// confirmation — the framework's commit-on-error policy handles
// the resulting skip cleanly).
func (h *Handler) handleMembershipRemoved(ctx context.Context, d messaging.GroupMembershipChangedData) error {
	if err := h.emitToUserPersonalRooms(
		ctx, d.UserIDs,
		event.GroupUserSelfRemove,
		messaging.GroupMembershipUserEvent{GroupID: d.GroupID},
	); err != nil {
		return fmt.Errorf("group-membership-changed: emit self-remove: %w", err)
	}

	groupRoom := room.GroupChat(d.GroupID)
	return h.emit.EmitToRooms(
		ctx,
		[]string{groupRoom},
		response.Success(event.GroupUserRemove, messaging.GroupUserMembershipChangeEvent{UserIDs: d.UserIDs}),
	)
}

// handleMembershipLeaved is the symmetric counterpart of
// handleMembershipRemoved — same dual-target shape, different
// event names, same order and same fail-fast policy.
func (h *Handler) handleMembershipLeaved(ctx context.Context, d messaging.GroupMembershipChangedData) error {
	if err := h.emitToUserPersonalRooms(
		ctx, d.UserIDs,
		event.GroupUserSelfLeave,
		messaging.GroupMembershipUserEvent{GroupID: d.GroupID},
	); err != nil {
		return fmt.Errorf("group-membership-changed: emit self-leave: %w", err)
	}

	groupRoom := room.GroupChat(d.GroupID)
	return h.emit.EmitToRooms(
		ctx,
		[]string{groupRoom},
		response.Success(event.GroupUserLeave, messaging.GroupUserMembershipChangeEvent{UserIDs: d.UserIDs}),
	)
}

// handleMembershipAdded is per-user only: each newly-added user
// hears "you were added to this group" in their personal room.
// No group-room emit — the existing members don't need a separate
// "new members joined" frame on this action (a future phase can
// add one).
func (h *Handler) handleMembershipAdded(ctx context.Context, d messaging.GroupMembershipChangedData) error {
	return h.emitToUserPersonalRooms(
		ctx, d.UserIDs,
		event.GroupUserAddMember,
		messaging.GroupMembershipUserEvent{GroupID: d.GroupID},
	)
}

// handleMembershipCreated is per-user only: each initial member
// hears "you are a member of this newly-created group." Same
// shape as handleMembershipAdded; the discriminator is the
// outbound event name.
func (h *Handler) handleMembershipCreated(ctx context.Context, d messaging.GroupMembershipChangedData) error {
	return h.emitToUserPersonalRooms(
		ctx, d.UserIDs,
		event.GroupMembershipCreated,
		messaging.GroupMembershipUserEvent{GroupID: d.GroupID},
	)
}

// emitToUserPersonalRooms is a private helper that builds the
// rooms slice from userIDs and broadcasts the event once via the
// batch primitive. Defensive against empty IDs; returns nil for
// empty input (a no-op broadcast is correct, not an error).
//
// Internal-to-this-handler by design: the four sub-handlers above
// would otherwise repeat the same five lines four times. If a
// future consumer needs the same shape, that's the moment to
// consider promoting this to a shared utility — not now.
func (h *Handler) emitToUserPersonalRooms(
	ctx context.Context,
	userIDs []string,
	eventName string,
	data any,
) error {
	if len(userIDs) == 0 {
		return nil
	}

	rooms := make([]string, 0, len(userIDs))
	for _, uid := range userIDs {
		if uid == "" {
			continue
		}
		rooms = append(rooms, room.UserPersonal(uid))
	}
	if len(rooms) == 0 {
		return nil
	}

	return h.emit.EmitToRooms(ctx, rooms, response.Success(eventName, data))
}
