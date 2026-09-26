// Package chattypingend is the application-layer orchestration for
// the CHAT_TYPING_END socket event. Symmetric counterpart of
// CHAT_TYPING_START: same RouteToUser delivery to the DIRECT-chat
// receiver, different inbound DTO (no MessageType), different
// outbound payload shape (no messageType), different event-name
// constant.
//
// Onion: depends only on application-layer ports/services and domain
// types. Socket.IO types never reach this package.
package chattypingend

import (
	"context"

	"socket-gateway-service/internal/application/response"
	"socket-gateway-service/internal/application/routing/dispatcher"
	"socket-gateway-service/internal/application/socketsession"
	"socket-gateway-service/internal/domain/chat/chatevent"
	"socket-gateway-service/internal/domain/event"
)

// UseCase is the interface the handler depends on.
type UseCase interface {
	Handle(ctx context.Context, socketID string, req Request) error
}

// Service is the canonical implementation.
type Service struct {
	dispatch dispatcher.Dispatcher
	sessions socketsession.SocketSessionStore
}

// NewService wires the use case from its two ports.
func NewService(
	dispatch dispatcher.Dispatcher,
	sessions socketsession.SocketSessionStore,
) *Service {
	return &Service{dispatch: dispatch, sessions: sessions}
}

// Handle validates the inbound payload, then routes CHAT_TYPING_END
// to the receiver. Returns silently on validation failure or
// missing-session so the fire-and-forget client contract holds.
func (s *Service) Handle(ctx context.Context, socketID string, req Request) error {
	if err := req.Validate(); err != nil {
		// TODO(observability): increment an invalid-payload metric.
		return nil
	}
	// Identity from the per-socket session store. Defensive !ok
	// against the disconnect-cleanup race.
	session, ok := s.sessions.Get(socketID)
	if !ok {
		return nil
	}
	senderID := session.UserID
	// Only DIRECT chats are implemented today, so the recipient is
	// exactly the receiver. (GROUP/CHANNEL will fan out more widely.)
	return s.dispatch.RouteToUser(ctx, req.ReceiverID, response.Success(event.ChatTypingEnd, chatevent.ChatTypingEndEvent{
		ChatID:   req.ChatID,
		SenderID: senderID,
	}))
}
