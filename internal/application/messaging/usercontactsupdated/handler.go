// Package usercontactsupdated is the application-layer handler for
// the user-contacts-updated Kafka topic. It consumes one message,
// decodes the envelope, and pushes the wrapped payload to the
// receiving user's personal Socket.IO room via the Emitter port.
//
// Onion: depends only on application-layer ports (Emitter) and
// domain types (envelope, payload, room builder, event constants).
// Sarama types never reach this package.
package usercontactsupdated

import (
	"context"
	"errors"
	"fmt"

	"github.com/matfa/api-gateway-websocket/internal/application/port"
	"github.com/matfa/api-gateway-websocket/internal/application/response"
	"github.com/matfa/api-gateway-websocket/internal/domain/chat/room"
	"github.com/matfa/api-gateway-websocket/internal/domain/event"
	"github.com/matfa/api-gateway-websocket/internal/domain/messaging"
)

// Handler implements port.TopicHandler for the user-contacts-updated
// topic. Stateless beyond its injected dependencies — the runner
// constructs one and reuses it across the consumer-group session.
type Handler struct {
	emit port.Emitter
}

// NewHandler wires the handler from its single dependency.
func NewHandler(emit port.Emitter) *Handler {
	return &Handler{emit: emit}
}

// Topic returns the Kafka topic this handler consumes.
func (*Handler) Topic() string { return messaging.TopicUserContactsUpdated }

// Group returns the consumer-group id under which this handler runs.
func (*Handler) Group() string { return messaging.GroupUserContactsSocket }

// Handle decodes one envelope of UserContactsUpdatedData and emits
// the contacts list to the receiving user's personal room. Returns
// an error on decode failure or missing userId; the runner logs and
// skips per the documented commit policy.
//
// TODO: handle undelivered contact synchronization/messages — when
// the target user has no active socket connection, the broadcast
// reaches an empty room and the sync event is effectively dropped.
// A future phase will persist the payload (e.g., per-user Redis key
// with a TTL) and replay on the next CHAT_JOIN-equivalent connect
// event. The shape of that work is handler-local plus a connect
// hook; the consumer framework does not need to change.
func (h *Handler) Handle(ctx context.Context, value []byte) error {
	env, err := messaging.DecodeEnvelope[messaging.UserContactsUpdatedData](value)

	if err != nil {
		return fmt.Errorf("user-contacts-updated: decode envelope: %w", err)
	}
	if env.Data.UserID == "" {
		return errors.New("user-contacts-updated: missing userId in payload")
	}
	target := room.UserPersonal(env.Data.UserID)
	payload := response.Success(event.UserSyncContacts, messaging.UserSyncContactsOutbound{
		Contacts: env.Data.NewContacts,
	})

	// Single-room target still goes through EmitToRooms (the multi-
	// room batch primitive) for consistency with every other
	// realtime fan-out site — the underlying Strategy A broadcast
	// handles a single-element rooms slice identically.
	return h.emit.EmitToRooms(ctx, []string{target}, payload)
}
