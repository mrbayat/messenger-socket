// Package conversationupdated is the application-layer handler for
// the conversation_updated Kafka topic. One topic, four action
// variants:
//
//   - archive_changed                 → emit conversation:updated:archive:chat
//   - pin_changed                     → emit conversation:updated:pin:chat
//   - group_edited                    → parsed-only stub (TODO)
//   - group.profile-picture.updated   → parsed-only stub (TODO)
//
// Decoding strategy mirrors the user-blocking-events template:
// envelope peek via KafkaEnvelope[json.RawMessage], then per-case
// Unmarshal inside the switch (each variant has its own data shape,
// unlike user-account-settings-updated where the data was shared).
//
// Onion: depends only on application-layer ports (Emitter) and
// domain types (envelope, payloads, room builder, event constants).
// Sarama types never reach this package — the framework's
// ConsumerRunner strips them before calling Handle.
package conversationupdated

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

// Handler implements port.TopicHandler for the conversation_updated
// topic. Stateless beyond its injected Emitter.
type Handler struct {
	emit port.Emitter
}

// NewHandler wires the handler from its single dependency.
func NewHandler(emit port.Emitter) *Handler {
	return &Handler{emit: emit}
}

// Topic returns the Kafka topic this handler consumes.
func (*Handler) Topic() string { return messaging.TopicConversationUpdated }

// Group returns the consumer-group id under which this handler runs.
func (*Handler) Group() string { return messaging.GroupConversationSocket }

// Handle decodes the envelope, peeks Action, and dispatches to the
// matching sub-handler. Unknown actions return an error — the
// framework's commit-on-error policy takes it from there.
func (h *Handler) Handle(ctx context.Context, value []byte) error {
	raw, err := messaging.DecodeEnvelope[json.RawMessage](value)
	if err != nil {
		return fmt.Errorf("conversation_updated: decode envelope: %w", err)
	}

	switch raw.Action {
	case messaging.ActionArchiveChanged:
		return h.handleArchiveChanged(ctx, raw.Data)
	case messaging.ActionPinChanged:
		return h.handlePinChanged(ctx, raw.Data)
	case messaging.ActionGroupEdited:
		return h.handleGroupEdited(ctx, raw.Data)
	case messaging.ActionGroupProfilePictureUpdated:
		return h.handleGroupProfilePictureUpdated(ctx, raw.Data)
	default:
		return fmt.Errorf("conversation_updated: unknown action %q", raw.Action)
	}
}

// handleArchiveChanged decodes the archive_changed payload and emits
// conversation:updated:archive:chat to the owner's personal room.
// Single-room target — still goes through EmitToRooms with a
// one-element slice for consistency with every other realtime
// fan-out site.
//
// The outbound payload renames conversationId → chatId — the
// gateway is the boundary that bridges conversation-service
// vocabulary to chat-client vocabulary.
func (h *Handler) handleArchiveChanged(ctx context.Context, data json.RawMessage) error {
	var p messaging.ArchiveChangedData
	if err := json.Unmarshal(data, &p); err != nil {
		return fmt.Errorf("conversation_updated: decode archive_changed: %w", err)
	}
	if p.UserID == "" || p.ConversationID == "" {
		return errors.New("conversation_updated: missing userId or conversationId in archive_changed")
	}
	target := room.UserPersonal(p.UserID)
	out := messaging.ArchiveChangedEvent{
		IsArchive: p.IsArchive,
		ChatID:    p.ConversationID,
	}
	return h.emit.EmitToRooms(ctx, []string{target}, response.Success(event.ConversationArchive, out))
}

// handlePinChanged decodes the pin_changed payload and emits
// conversation:updated:pin:chat to the owner's personal room. Same
// shape and routing as handleArchiveChanged; conversationId → chatId
// rename applies identically.
func (h *Handler) handlePinChanged(ctx context.Context, data json.RawMessage) error {
	var p messaging.PinChangedData
	if err := json.Unmarshal(data, &p); err != nil {
		return fmt.Errorf("conversation_updated: decode pin_changed: %w", err)
	}
	if p.UserID == "" || p.ConversationID == "" {
		return errors.New("conversation_updated: missing userId or conversationId in pin_changed")
	}
	target := room.UserPersonal(p.UserID)
	out := messaging.PinChangedEvent{
		IsPin:  p.IsPin,
		ChatID: p.ConversationID,
	}
	return h.emit.EmitToRooms(ctx, []string{target}, response.Success(event.ConversationPin, out))
}

// handleGroupEdited decodes the group_edited payload for
// wire-contract validation and returns nil. The realtime fan-out
// is deferred to a future phase.
//
// TODO: implement realtime group metadata synchronization. Currently
// this action is parsed for wire-contract validation only — a
// malformed message fails here loudly rather than landing as a
// silent zero-valued struct in the future implementation. The
// future phase resolves group members (via a GroupMemberService
// introduced at that time), builds personal-room targets, and
// performs a single batch broadcast — same shape as the
// user-account-settings picture-update fan-out.
func (h *Handler) handleGroupEdited(_ context.Context, data json.RawMessage) error {
	var p messaging.GroupEditedData
	if err := json.Unmarshal(data, &p); err != nil {
		return fmt.Errorf("conversation_updated: decode group_edited: %w", err)
	}
	_ = p
	return nil
}

// handleGroupProfilePictureUpdated decodes the
// group.profile-picture.updated payload for wire-contract
// validation and returns nil. Realtime fan-out deferred.
//
// TODO: implement realtime group profile picture synchronization.
// Symmetric with the group_edited TODO above: same future
// GroupMemberService lookup, same batch broadcast pattern, separate
// outbound event-name constant when that phase ships.
func (h *Handler) handleGroupProfilePictureUpdated(_ context.Context, data json.RawMessage) error {
	var p messaging.GroupProfilePictureUpdatedData
	if err := json.Unmarshal(data, &p); err != nil {
		return fmt.Errorf("conversation_updated: decode group.profile-picture.updated: %w", err)
	}
	_ = p
	return nil
}
