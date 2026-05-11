// Package typingbroadcaster owns the shared fan-out pipeline for
// realtime typing events. CHAT_TYPING_START and CHAT_TYPING_END (and
// any future typing-shaped event) call into the single method here
// rather than reimplementing "resolve active users → drop the sender
// → build personal rooms → broadcast" each time.
//
// Extraction rationale: two distinct events ran the exact same
// pipeline differing only in (a) the outbound payload struct shape
// and (b) the event-name constant. The textbook moment to factor
// out is "two call sites doing the same thing"; we did. Adding a
// third typing-shaped event (e.g., pause) is now one handler + one
// payload struct, with zero new orchestration.
//
// Onion: this package depends only on the application port
// (Emitter), an existing application service (ActiveChatSessionService),
// the centralised room builder, and the response wrapper. It exposes
// one interface for the use cases to depend on.
package typingbroadcaster

import (
	"context"

	"github.com/matfa/api-gateway-websocket/internal/application/port"
	activechatsessionsvc "github.com/matfa/api-gateway-websocket/internal/application/service/activechatsession"
	"github.com/matfa/api-gateway-websocket/internal/application/response"
	"github.com/matfa/api-gateway-websocket/internal/domain/chat/room"
)

// TypingBroadcaster is the application-layer abstraction every
// typing-shaped event broadcasts through.
//
// Why a single method and not one-per-event: typing events are
// shaped identically on the broadcast path (same recipients, same
// fan-out, same wrap-in-response step). Splitting into per-event
// methods would couple the interface to the event catalogue and
// force a change here every time a new typing variant ships.
//
// Why `payload any` rather than generics: the broadcaster is
// intentionally generic over event payloads — two distinct outbound
// shapes today (start carries messageType, end does not), more
// likely tomorrow. Constraining via generics + a Marshaller bound
// would force every payload type into a synthetic interface for
// zero observable benefit; `any` lands at the same JSON path the
// existing Emitter port uses for every other event.
type TypingBroadcaster interface {
	// BroadcastToOtherActiveUsers resolves the users currently
	// active in chatID, drops senderID from the recipients (so the
	// sender doesn't echo back to themselves), builds the
	// per-recipient personal-room targets, wraps payload in the
	// standard response envelope keyed on eventName, and fans the
	// frame out in a single underlying batch broadcast.
	//
	// No-op early return when no other user is active. Validation
	// of payload-specific fields (chatType, messageType, …) is the
	// caller's responsibility — this method assumes chatID is
	// non-empty and trusts the caller has validated its DTO.
	BroadcastToOtherActiveUsers(
		ctx context.Context,
		chatID string,
		senderID string,
		eventName string,
		payload any,
	) error
}

// Service is the canonical implementation.
type Service struct {
	activeChat activechatsessionsvc.ActiveChatSessionService
	emit       port.Emitter
}

// NewService wires the broadcaster from its two dependencies.
func NewService(
	activeChat activechatsessionsvc.ActiveChatSessionService,
	emit port.Emitter,
) *Service {
	return &Service{
		activeChat: activeChat,
		emit:       emit,
	}
}

// BroadcastToOtherActiveUsers implements TypingBroadcaster.
func (s *Service) BroadcastToOtherActiveUsers(
	ctx context.Context,
	chatID string,
	senderID string,
	eventName string,
	payload any,
) error {
	users, err := s.activeChat.ListActiveUsers(ctx, chatID, senderID)
	if err != nil {
		return err
	}
	if len(users) == 0 {
		return nil
	}

	rooms := make([]string, len(users))
	for i, u := range users {
		rooms[i] = room.UserPersonal(u)
	}

	return s.emit.EmitToRooms(ctx, rooms, response.Success(eventName, payload))
}
