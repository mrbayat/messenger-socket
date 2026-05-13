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
	domainsocketio "github.com/matfa/api-gateway-websocket/internal/domain/socketio"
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
	errors   domainsocketio.SocketErrorResponder
}

// NewService wires the use case from its three ports.
func NewService(
	resolver presenceresolversvc.PresenceResolver,
	emit port.Emitter,
	errors domainsocketio.SocketErrorResponder,
) *Service {
	return &Service{resolver: resolver, emit: emit, errors: errors}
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

	// Validation failure is a CLIENT-side bug → BAD_REQUEST. The
	// validator's err is observability-only; never reaches the wire.
	if err := req.Validate(); err != nil {
		// TODO(observability): log err with event + socket id.
		_ = err
		return s.errors.EmitBadRequest(ctx, socketID)
	}

	// The resolver folds visibility-deny and downstream errors into
	// the hidden shape with err == nil. A non-nil err here means an
	// internal failure (gRPC, resolver-internal) →
	// INTERNAL_SERVER_ERROR.
	resolved, err := s.resolver.Resolve(ctx, requesterID, req.UserID)
	if err != nil {
		// TODO(observability): log err here.
		_ = err
		return s.errors.EmitInternalError(ctx, socketID)
	}

	data := presence.UserPresenceUpdateData{
		UserID:   req.UserID,
		Presence: resolved,
	}
	return s.emit.EmitToSocket(ctx, socketID, response.Success(event.UserPresenceUpdate, data))
}
