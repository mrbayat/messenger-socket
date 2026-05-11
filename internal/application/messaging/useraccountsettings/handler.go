// Package useraccountsettings is the application-layer handler for
// the user-account-settings-updated Kafka topic. One topic, two
// action variants today:
//
//   - UserProfileUpdated        — self-targeted; emits to the owner's
//     personal room only.
//   - UserProfilePictureUpdated — contact fan-out; emits to every
//     contact's personal room in ONE
//     batch broadcast.
//
// Both variants share the same data shape (just userId), so the
// per-action sub-handlers receive a decoded UserAccountSettingsData
// and the dispatch loop decodes once outside the switch — a small
// divergence from the blocking-events template where each variant
// had its own data type.
//
// Onion: depends only on application-layer ports (Emitter,
// UserContactService) and domain types (envelope, payload, room
// builder, event/contact constants). Sarama types never reach this
// package — the framework's ConsumerRunner strips them.
package useraccountsettings

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/matfa/api-gateway-websocket/internal/application/port"
	"github.com/matfa/api-gateway-websocket/internal/application/response"
	usercontactsvc "github.com/matfa/api-gateway-websocket/internal/application/service/usercontact"
	"github.com/matfa/api-gateway-websocket/internal/domain/chat/room"
	"github.com/matfa/api-gateway-websocket/internal/domain/contact"
	"github.com/matfa/api-gateway-websocket/internal/domain/event"
	"github.com/matfa/api-gateway-websocket/internal/domain/messaging"
)

// Handler implements port.TopicHandler for the
// user-account-settings-updated topic. Stateless beyond its two
// injected ports; constructed once and reused across the
// consumer-group session.
type Handler struct {
	emit     port.Emitter
	contacts usercontactsvc.UserContactService
}

// NewHandler wires the handler from its dependencies.
func NewHandler(emit port.Emitter, contacts usercontactsvc.UserContactService) *Handler {
	return &Handler{emit: emit, contacts: contacts}
}

// Topic returns the Kafka topic this handler consumes.
func (*Handler) Topic() string { return messaging.TopicUserAccountSettingsUpdated }

// Group returns the consumer-group id under which this handler runs.
func (*Handler) Group() string { return messaging.GroupUserAccountSettingsSocket }

// Handle decodes the envelope, the (shared) data block, validates,
// and dispatches by action.
//
// Decode strategy (Strategy A, shared-data variant): first pass
// decodes the envelope with json.RawMessage as the Data placeholder
// to peek Action; second pass unmarshals the RawMessage into the
// concrete data type — but because both variants share the same
// shape, that second pass is done ONCE outside the action switch
// rather than duplicated per case. Adding a future variant whose
// shape diverges would move its Unmarshal back inside its case arm.
func (h *Handler) Handle(ctx context.Context, value []byte) error {
	raw, err := messaging.DecodeEnvelope[json.RawMessage](value)
	if err != nil {
		return fmt.Errorf("user-account-settings-updated: decode envelope: %w", err)
	}

	var data messaging.UserAccountSettingsData
	if err := json.Unmarshal(raw.Data, &data); err != nil {
		return fmt.Errorf("user-account-settings-updated: decode data: %w", err)
	}
	if data.UserID == "" {
		return errors.New("user-account-settings-updated: missing userId in payload")
	}

	switch raw.Action {
	case messaging.ActionUserProfileUpdated:
		return h.handleProfileUpdated(ctx, data)
	case messaging.ActionUserProfilePictureUpdated:
		return h.handleProfilePictureUpdated(ctx, data)
	default:
		return fmt.Errorf("user-account-settings-updated: unknown action %q", raw.Action)
	}
}

// handleProfileUpdated emits user:update:profile to the owner's
// personal room. Single-room target — still goes through EmitToRooms
// with a one-element slice for consistency with every other
// realtime fan-out site; the underlying Strategy A batch broadcast
// handles a single-element rooms slice identically.
func (h *Handler) handleProfileUpdated(ctx context.Context, data messaging.UserAccountSettingsData) error {
	target := room.UserPersonal(data.UserID)

	return h.emit.EmitToRooms(ctx, []string{target}, response.Success(event.UserUpdateProfile, data))
}

// handleProfilePictureUpdated resolves the owner's contacts and
// fans the picture-update event out to all of their personal rooms
// in one batch broadcast. The payload carries the OWNER's userId
// (data.UserID) — each contact's client uses it to refresh that
// specific avatar.
//
// TODO: persist undelivered profile picture sync events. When a
// contact has no active socket connection, the broadcast reaches
// an empty room slot and the event is effectively dropped. A
// future phase will persist the payload (per-user Redis key with a
// TTL) and replay on the next CHAT_JOIN-equivalent connect event —
// same pattern as the contacts- and blocking-undelivered TODOs.
// Handler-local; the consumer framework does not need to change.
//
// The self-emit variant (handleProfileUpdated) does not carry this
// TODO because if the owner is offline, there is no realtime UI to
// refresh — the next connect will fetch fresh state anyway.
func (h *Handler) handleProfilePictureUpdated(ctx context.Context, data messaging.UserAccountSettingsData) error {
	contacts, err := h.contacts.GetContacts(ctx, data.UserID, contact.ContactTypeAll)
	if err != nil {
		return fmt.Errorf("user-account-settings-updated: get contacts: %w", err)
	}
	if len(contacts) == 0 {
		// No contacts → no recipients → nothing to broadcast. Not
		// an error: a brand-new user with zero contacts is valid.
		return nil
	}

	// Pre-size the rooms slice to avoid allocator-growth churn on
	// long contact lists. GetContacts returns the contact set as
	// map[string]struct{} where the KEY is the contact's user id —
	// no field access needed.
	rooms := make([]string, 0, len(contacts))
	for contactUserID := range contacts {
		rooms = append(rooms, room.UserPersonal(contactUserID))
	}

	// Single batch broadcast — Emitter.EmitToRooms marshals once
	// and the Socket.IO adapter unions the rooms into one Redis
	// PUBLISH. Per-contact emit loop is explicitly forbidden.
	return h.emit.EmitToRooms(ctx, rooms, response.Success(event.UserUpdateProfilePicture, data))
}
