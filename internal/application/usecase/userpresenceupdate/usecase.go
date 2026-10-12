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
	"fmt"
	"log/slog"

	"github.com/matfagroup/otelkit/logkit"

	"socket-gateway-service/internal/application/response"
	"socket-gateway-service/internal/application/routing/dispatcher"
	presenceresolversvc "socket-gateway-service/internal/application/service/presenceresolver"
	userpresenceupdatevalidatorsvc "socket-gateway-service/internal/application/service/userpresenceupdatevalidator"
	"socket-gateway-service/internal/application/socketsession"
	"socket-gateway-service/internal/domain/event"
	"socket-gateway-service/internal/domain/presence"
	domainsocketio "socket-gateway-service/internal/domain/socketio"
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
	resolver  presenceresolversvc.PresenceResolver
	dispatch  dispatcher.Dispatcher
	errors    domainsocketio.SocketErrorResponder
	sessions  socketsession.SocketSessionStore
	validator *userpresenceupdatevalidatorsvc.Service
}

// NewService wires the use case from its four ports.
func NewService(
	resolver presenceresolversvc.PresenceResolver,
	dispatch dispatcher.Dispatcher,
	errors domainsocketio.SocketErrorResponder,
	sessions socketsession.SocketSessionStore,
) *Service {
	return &Service{
		resolver:  resolver,
		dispatch:  dispatch,
		errors:    errors,
		sessions:  sessions,
		validator: userpresenceupdatevalidatorsvc.NewService(),
	}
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

	if err := s.validator.Validate(userpresenceupdatevalidatorsvc.Payload{UserID: req.UserID}); err != nil {
		slog.WarnContext(ctx, "bad request: validation failed",
			slog.String("event", event.UserPresenceUpdate),
			slog.String("socket_id", socketID),
			slog.Any("error", err),
			logkit.Component("userpresenceupdate"),
		)
		return s.errors.EmitBadRequest(ctx, socketID)
	}

	// The resolver folds visibility-deny and downstream errors into
	// the hidden shape with err == nil. A non-nil err here means an
	// internal failure (gRPC, resolver-internal) →
	// INTERNAL_SERVER_ERROR.
	resolved, err := s.resolve(ctx, session, req.UserID)
	fmt.Println("aaaaaaaaaaaaaaaa 2222 Status:", *resolved.Status)
	fmt.Println("aaaaaaaaaaaaaaaa 2222 LastSeenAt:", resolved.LastSeenAt)
	if err != nil {
		// TODO(observability): log err here.
		_ = err
		return s.errors.EmitInternalError(ctx, socketID)
	}

	data := presence.UserPresenceUpdateData{
		UserID:   req.UserID,
		Presence: resolved,
	}
	return s.dispatch.EmitLocal(ctx, socketID, response.Success(event.UserPresenceUpdate, data))
}

// isSelfChat reports whether the requester asked about their own presence.
func isSelfChat(session socketsession.UserSessionData, userID string) bool {
	return userID == session.UserID
}

// resolve returns the requester's view of userID's presence. A user asking
// about themselves is online by definition (this socket is connected), so
// the resolver is skipped.
func (s *Service) resolve(ctx context.Context, session socketsession.UserSessionData, userID string) (presence.ResolvedPresence, error) {
	fmt.Println("aaaaaaaaaaaaaaaa 1111", session.UserID, userID)
	if isSelfChat(session, userID) {
		online := presence.PresenceStatusOnline
		return presence.ResolvedPresence{Status: &online}, nil
	}
	return s.resolver.Resolve(ctx, session.UserID, userID)
}
