// Package userpresenceupdate is the application-layer orchestration
// for the user:presence:update Socket.IO event. The flow is trivial
// (decode → resolve → emit) but a dedicated use case is kept for
// consistency with chatjoin: every event handler stays trivially
// thin, and future logic (rate limit, broadcast-to-other-devices,
// analytics) accretes here in one file rather than triggering a
// "promote handler logic to a use case" refactor.
package userpresenceupdate

import (
	"context"

	"github.com/matfa/api-gateway-websocket/internal/application/port"
	"github.com/matfa/api-gateway-websocket/internal/application/response"
	presenceresolversvc "github.com/matfa/api-gateway-websocket/internal/application/service/presenceresolver"
	"github.com/matfa/api-gateway-websocket/internal/domain/event"
	"github.com/matfa/api-gateway-websocket/internal/domain/presence"
)

// UseCase is the interface the handler depends on.
type UseCase interface {
	// Handle decodes/validates the inbound payload, resolves the
	// privacy-aware presence view, and emits user:presence:update
	// back to the originating socket.
	Handle(ctx context.Context, socketID string, req Request) error
}

// Service is the canonical implementation.
type Service struct {
	resolver presenceresolversvc.PresenceResolver
	emit     port.Emitter
}

// NewService wires the use case from its two ports.
func NewService(resolver presenceresolversvc.PresenceResolver, emit port.Emitter) *Service {
	return &Service{resolver: resolver, emit: emit}
}

// placeholderUserID is the hardcoded requester id pending the auth
// session integration. Same TODO style as Phase 6's heartbeat /
// Phase 16's chatjoin so a single grep finds every placeholder when
// auth lands.
const placeholderUserID = "test-user"

// Handle runs the 3-step flow.
func (s *Service) Handle(ctx context.Context, socketID string, req Request) error {
	// TODO(phase-X): replace placeholderUserID with the value from the
	// authenticated socket session.
	requesterID := placeholderUserID

	if err := req.Validate(); err != nil {
		return s.emitError(ctx, socketID, err.Error())
	}

	// The resolver folds visibility-deny and downstream errors into
	// the hidden shape; the only error this can produce is input-
	// validation (empty IDs), which we already prevented above.
	resolved, err := s.resolver.Resolve(ctx, requesterID, req.UserID)
	if err != nil {
		return s.emitError(ctx, socketID, err.Error())
	}

	data := presence.UserPresenceUpdateData{
		UserID:   req.UserID,
		Presence: resolved,
	}
	return s.emit.EmitToSocket(ctx, socketID, response.Success(event.UserPresenceUpdate, data))
}

// emitError sends an Error response to the originating socket. Used
// on the validation-failure path so the client always gets a
// structured event rather than a silent drop.
func (s *Service) emitError(ctx context.Context, socketID, msg string) error {
	return s.emit.EmitToSocket(ctx, socketID,
		response.Error(event.UserPresenceUpdate, errorPayload{Message: msg}))
}

// errorPayload is the data shape for an error user:presence:update.
type errorPayload struct {
	Message string `json:"message"`
}
