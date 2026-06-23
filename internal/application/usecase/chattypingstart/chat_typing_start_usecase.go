// Package chattypingstart is the application-layer orchestration for
// the CHAT_TYPING_START socket event.
//
// As of the typing-end phase the actual broadcast pipeline lives in
// the shared TypingBroadcaster — this use case only owns the
// event-specific bits: the inbound DTO (with its messageType branch),
// the sender placeholder, and the outbound payload shape. Everything
// else (active-user resolution, sender exclusion, room building,
// response wrapping, batch broadcast) is one BroadcastToOtherActiveUsers
// call.
//
// Onion: depends only on application-layer ports/services and domain
// types. Socket.IO types never reach this package.
package chattypingstart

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

// Handle validates the inbound payload (applying the MessageType
// default in place), then hands off to the shared TypingBroadcaster
// with this event's outbound shape. Returns silently on validation
// failure or missing-session so the fire-and-forget client contract
// holds.
func (s *Service) Handle(ctx context.Context, socketID string, req Request) error {
	if err := req.Validate(); err != nil {
		// TODO(observability): increment an invalid-payload metric so
		// malformed clients are visible without logging here.
		return nil
	}
	// Identity from the per-socket session store. Auth middleware
	// guarantees an entry by the time this runs; !ok branch is
	// defensive against the disconnect-cleanup race.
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
		event.ChatTypingStart,
		chatevent.ChatTypingStartEvent{
			ChatID:      req.ChatID,
			SenderID:    senderID,
			MessageType: req.MessageType,
		},
	)
}
