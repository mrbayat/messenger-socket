// Package useraccountsettings is the application-layer handler for
// the user-account-settings-updated Kafka topic. One topic, one
// action variant today:
//
//   - UserProfileUpdated — self-targeted; emits to the owner's
//     personal room only.
//
// (Profile-picture changes are handled on the dedicated
// user.profile-picture.events consumer, not here.)
//
// Onion: depends only on the application-layer Emitter port and
// domain types (envelope, payload, room builder, event constants).
// Sarama types never reach this package — the framework's
// ConsumerRunner strips them.
package useraccountsettings

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"socket-gateway-service/internal/application/port"
	"socket-gateway-service/internal/application/response"
	"socket-gateway-service/internal/domain/chat/room"
	"socket-gateway-service/internal/domain/event"
	"socket-gateway-service/internal/domain/messaging"
)

// Handler implements port.TopicHandler for the
// user-account-settings-updated topic. Stateless beyond its single
// injected port; constructed once and reused across the
// consumer-group session.
type Handler struct {
	emit port.Emitter
}

// NewHandler wires the handler from its dependencies.
func NewHandler(emit port.Emitter) *Handler {
	return &Handler{emit: emit}
}

// Topic returns the Kafka topic this handler consumes.
func (*Handler) Topic() string { return messaging.TopicUserAccountSettingsUpdated }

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
