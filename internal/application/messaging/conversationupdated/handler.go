// Package conversationupdated is the application-layer handler for
// the conversation_updated Kafka topic. One topic, two action
// variants:
//
//   - group_edited                    → emit group:update:info to every member
//   - group.profile-picture.updated   → emit group:update:profile-picture to every member
//
// Decoding strategy mirrors the user-blocking-events template:
// envelope peek via KafkaEnvelope[json.RawMessage], then per-case
// Unmarshal inside the switch (each variant has its own data shape,
// unlike user-account-settings-updated where the data was shared).
//
// Onion: depends only on application-layer ports (Emitter) and
// services (UserGroupsService), plus domain types (envelope,
// payloads, room builder, event constants). Sarama types never
// reach this package — the framework's ConsumerRunner strips them
// before calling Handle.
package conversationupdated

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"socket-gateway-service/internal/application/port"
	"socket-gateway-service/internal/application/response"
	usergroupssvc "socket-gateway-service/internal/application/service/usergroups"
	"socket-gateway-service/internal/domain/chat/room"
	"socket-gateway-service/internal/domain/event"
	"socket-gateway-service/internal/domain/messaging"
)

// Handler implements port.TopicHandler for the conversation_updated
// topic. userGroups powers the per-member fanout in both action
// branches (handleGroupEdited and handleGroupProfilePictureUpdated).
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
func (*Handler) Topic() string { return messaging.TopicConversationUpdated }

// Handle decodes the envelope, peeks Action, and dispatches to the
// matching sub-handler. Unknown actions return an error — the
// framework's commit-on-error policy takes it from there.
func (h *Handler) Handle(ctx context.Context, value []byte) error {
	raw, err := messaging.DecodeEnvelope[json.RawMessage](value)
	if err != nil {
		return fmt.Errorf("conversation_updated: decode envelope: %w", err)
	}

	switch raw.Action {
	case messaging.ActionGroupEdited:
		return h.handleGroupEdited(ctx, raw.Data)
	case messaging.ActionGroupProfilePictureUpdated:
		return h.handleGroupProfilePictureUpdated(ctx, raw.Data)
	default:
		return fmt.Errorf("conversation_updated: unknown action %q", raw.Action)
	}
}

// handleGroupEdited fans the new group name/description out to every
// member of the group. The inbound payload's ConversationID field
// (snake_case "conversation_id" on the wire) is renamed to GroupID
// on outbound — gateway-as-vocabulary-bridge pattern.
func (h *Handler) handleGroupEdited(ctx context.Context, data json.RawMessage) error {
	var p messaging.GroupEditedData
	if err := json.Unmarshal(data, &p); err != nil {
		return fmt.Errorf("conversation_updated: decode group_edited: %w", err)
	}
	if p.ConversationID == "" {
		return errors.New("conversation_updated: missing conversation_id in group_edited")
	}

	out := messaging.GroupUpdateInfoEvent{
		GroupName:   p.GroupName,
		Description: p.Description,
		GroupID:     p.ConversationID, // vocabulary rename: producer's conversation_id → client's groupId
	}
	return h.fanoutToGroupMembers(ctx, p.ConversationID, event.GroupUpdateInfo, out)
}

// handleGroupProfilePictureUpdated fans the avatar-changed
// notification out to every member. Structurally identical to
// handleGroupEdited modulo the event name and outbound payload —
// both share the same private fan-out helper. The avatar URL
// itself is not on the wire; clients refetch the picture
// out-of-band on receipt.
func (h *Handler) handleGroupProfilePictureUpdated(ctx context.Context, data json.RawMessage) error {
	var p messaging.GroupProfilePictureUpdatedData
	if err := json.Unmarshal(data, &p); err != nil {
		return fmt.Errorf("conversation_updated: decode group.profile-picture.updated: %w", err)
	}
	if p.ConversationID == "" {
		return errors.New("conversation_updated: missing conversation_id in group.profile-picture.updated")
	}

	out := messaging.GroupUpdateProfilePictureEvent{
		GroupID: p.ConversationID, // vocabulary rename
	}
	return h.fanoutToGroupMembers(ctx, p.ConversationID, event.GroupUpdateProfilePicture, out)
}

// fanoutToGroupMembers resolves every member of the group via
// UserGroupsService (Redis-first with gRPC fallback), builds the
// per-member personal-room targets, and fans the event out in ONE
// batch broadcast. Defensive against empty user IDs from the
// upstream; returns nil on an empty group (no error, no broadcast).
//
// Internal-to-this-handler by design: two call sites in this file
// (handleGroupEdited, handleGroupProfilePictureUpdated) make
// extracting locally the right move. Promotion to a shared helper
// (alongside group-chat-events's near-identical
// broadcastDeletedForEveryone) waits for a third consumer to need
// the shape — the established "two = extract locally; three =
// promote out" threshold.
func (h *Handler) fanoutToGroupMembers(
	ctx context.Context,
	groupID string,
	eventName string,
	payload any,
) error {
	members, err := h.userGroups.GetGroupMembers(ctx, groupID)
	if err != nil {
		return fmt.Errorf("conversation_updated: get group members: %w", err)
	}
	if len(members) == 0 {
		// Empty group → no recipients → nothing to broadcast.
		return nil
	}

	rooms := make([]string, 0, len(members))
	for uid := range members {
		if uid == "" {
			continue // defensive: empty id would build "user:room:"
		}
		rooms = append(rooms, room.UserPersonal(uid))
	}
	if len(rooms) == 0 {
		return nil
	}

	// Single batch broadcast — EmitToRooms marshals once and the
	// adapter unions all rooms into one Redis PUBLISH. Per-user
	// emit loop is forbidden.
	return h.emit.EmitToRooms(ctx, rooms, response.Success(eventName, payload))
}
