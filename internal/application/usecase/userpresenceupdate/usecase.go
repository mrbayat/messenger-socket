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
	"github.com/matfa/api-gateway-websocket/internal/application/socketsession"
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
	sessions socketsession.SocketSessionStore
}

// NewService wires the use case from its four ports.
func NewService(
	resolver presenceresolversvc.PresenceResolver,
	emit port.Emitter,
	errors domainsocketio.SocketErrorResponder,
	sessions socketsession.SocketSessionStore,
) *Service {
	return &Service{resolver: resolver, emit: emit, errors: errors, sessions: sessions}
}

// Handle runs the 3-step flow.
func (s *Service) Handle(ctx context.Context, socketID string, req Request) error {
	// Identity from the per-socket session store. Auth middleware
	// guarantees an entry; defensive !ok branch returns nil
	// silently (no double-ACCESS_DENIED with the middleware).
	session, ok := s.sessions.Get(socketID)
	if !ok {
		return nil
	}
	requesterID := session.UserID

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
