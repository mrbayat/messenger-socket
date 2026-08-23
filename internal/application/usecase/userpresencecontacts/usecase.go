// Package userpresencecontacts is the application-layer orchestration
// for the user:presence:contacts Socket.IO event — the batch sibling
// of user:presence:update. Flow: decode → Validate → ResolveMany →
// emit. A dedicated use case keeps the handler thin and matches the
// project convention that every inbound event owns its own use case.
package userpresencecontacts

import (
	"context"
	"log/slog"

	"github.com/matfagroup/otelkit/logkit"

	"socket-gateway-service/internal/application/response"
	"socket-gateway-service/internal/application/routing/dispatcher"
	presenceresolversvc "socket-gateway-service/internal/application/service/presenceresolver"
	userpresencecontactsvalidatorsvc "socket-gateway-service/internal/application/service/userpresencecontactsvalidator"
	"socket-gateway-service/internal/application/socketsession"
	"socket-gateway-service/internal/domain/event"
	"socket-gateway-service/internal/domain/presence"
	domainsocketio "socket-gateway-service/internal/domain/socketio"
)

// UseCase is the interface the handler depends on.
type UseCase interface {
	// Handle decodes/validates the inbound payload, batch-resolves
	// privacy-aware presence views, and emits user:presence:contacts:ack
	// back to the originating socket.
	Handle(ctx context.Context, socketID string, req Request) error
}

// Service is the canonical implementation.
type Service struct {
	resolver  presenceresolversvc.PresenceResolver
	dispatch  dispatcher.Dispatcher
	errors    domainsocketio.SocketErrorResponder
	sessions  socketsession.SocketSessionStore
	validator *userpresencecontactsvalidatorsvc.Service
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
		validator: userpresencecontactsvalidatorsvc.NewService(),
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
	requesterID := session.UserID

	if err := s.validator.Validate(userpresencecontactsvalidatorsvc.Payload{UserIDs: req.UserIDs}); err != nil {
		slog.WarnContext(ctx, "bad request: validation failed",
			slog.String("event", event.UserPresenceContacts),
			slog.String("socket_id", socketID),
			slog.Any("error", err),
			logkit.Component("userpresencecontacts"),
		)
		return s.errors.EmitBadRequest(ctx, socketID)
	}

	// ResolveMany propagates downstream errors (unlike single
	// Resolve, which folds them). A non-nil err here is an internal
	// failure → INTERNAL_SERVER_ERROR.
	resolved, err := s.resolver.ResolveMany(ctx, requesterID, req.UserIDs)
	if err != nil {
		// TODO(observability): log err here.
		_ = err
		return s.errors.EmitInternalError(ctx, socketID)
	}

	// Preserve inbound order. Missing map entries become the hidden
	// shape (zero ResolvedPresence) — defensive; ResolveMany always
	// populates every requested id on success.
	presences := make([]presence.UserPresenceUpdateData, 0, len(req.UserIDs))
	for _, uid := range req.UserIDs {
		presences = append(presences, presence.UserPresenceUpdateData{
			UserID:   uid,
			Presence: resolved[uid],
		})
	}

	data := presence.UserPresenceContactsData{Presences: presences}
	return s.dispatch.EmitLocal(ctx, socketID, response.Success(event.UserPresenceContactsAck, data))
}
