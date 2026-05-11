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

	typingbroadcastersvc "github.com/matfa/api-gateway-websocket/internal/application/service/typingbroadcaster"
	"github.com/matfa/api-gateway-websocket/internal/domain/chat/chatevent"
	"github.com/matfa/api-gateway-websocket/internal/domain/event"
)

// UseCase is the interface the handler depends on.
type UseCase interface {
	Handle(ctx context.Context, socketID string, req Request) error
}

// Service is the canonical implementation.
type Service struct {
	broadcaster typingbroadcastersvc.TypingBroadcaster
}

// NewService wires the use case from its single dependency.
func NewService(broadcaster typingbroadcastersvc.TypingBroadcaster) *Service {
	return &Service{broadcaster: broadcaster}
}

// placeholderUserID is the hardcoded sender id pending the auth
// session integration. Same TODO style and value as the other
// chat-event use cases so a single grep finds every site to update
// when auth lands.
//
// TODO(auth): replace placeholderUserID with the value from the
// authenticated socket session.
const placeholderUserID = "test-user"

// Handle validates the inbound payload, then hands off to the shared
// TypingBroadcaster with this event's outbound shape. Returns
// silently on validation failure to honour the fire-and-forget
// client contract.
func (s *Service) Handle(ctx context.Context, _ string, req Request) error {
	if err := req.Validate(); err != nil {
		// TODO(observability): increment an invalid-payload metric.
		return nil
	}
	senderID := placeholderUserID
	return s.broadcaster.BroadcastToOtherActiveUsers(
		ctx,
		req.ChatID,
		senderID,
		event.ChatTypingEnd,
		chatevent.ChatTypingEndEvent{
			ChatID:   req.ChatID,
			SenderID: senderID,
		},
	)
}
