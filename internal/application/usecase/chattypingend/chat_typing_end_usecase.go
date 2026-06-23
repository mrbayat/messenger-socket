// Package chattypingend is the application-layer orchestration for
// the CHAT_TYPING_END socket event. Symmetric counterpart of
// CHAT_TYPING_START: same fan-out pipeline (via the shared
// TypingBroadcaster), different inbound DTO (no MessageType),
// different outbound payload shape (no messageType), different
// event-name constant.
//
// Onion: depends only on application-layer services and domain
// types. Socket.IO types never reach this package.
package chattypingend

import (
	"context"

	typingbroadcastersvc "socket-gateway-service/internal/application/service/typingbroadcaster"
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
	broadcaster typingbroadcastersvc.TypingBroadcaster
	sessions    socketsession.SocketSessionStore
}

// NewService wires the use case from its two ports.
func NewService(
	broadcaster typingbroadcastersvc.TypingBroadcaster,
	sessions socketsession.SocketSessionStore,
) *Service {
	return &Service{broadcaster: broadcaster, sessions: sessions}
}

// Handle validates the inbound payload, then hands off to the shared
// TypingBroadcaster with this event's outbound shape. Returns
// silently on validation failure / missing-session to honour the
// fire-and-forget client contract.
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
	// Only DIRECT chats are implemented today, so the recipient set is
	// exactly the receiver. (GROUP/CHANNEL will resolve a wider set here.)
	userIds := []string{req.ReceiverID}
	return s.broadcaster.BroadcastToOtherActiveUsers(
		ctx,
		req.ChatID,
		senderID,
		userIds,
		event.ChatTypingEnd,
		chatevent.ChatTypingEndEvent{
			ChatID:   req.ChatID,
			SenderID: senderID,
		},
	)
}
