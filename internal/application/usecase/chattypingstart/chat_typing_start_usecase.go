// Package chattypingstart is the application-layer orchestration for
// the CHAT_TYPING_START socket event. It composes:
//
//   - ActiveChatSessionService — resolves currently-active users in a chat
//   - Emitter                  — single-call multi-room broadcast
//
// CHAT_TYPING_START is fire-and-forget from the client's perspective:
// no ACK, no error frame back to the sender. Server-side, the use
// case looks up everyone else active in the chat, builds their
// personal-room names, and fans the typing event out in a single
// underlying broadcast. The broadcast strategy lives in the Emitter
// implementation (Strategy A — variadic .To(rooms...).Emit).
//
// Onion: depends only on application-layer ports/services and domain
// types. Socket.IO types never reach this package.
package chattypingstart

import (
	"context"

	"github.com/matfa/api-gateway-websocket/internal/application/port"
	"github.com/matfa/api-gateway-websocket/internal/application/response"
	activechatsessionsvc "github.com/matfa/api-gateway-websocket/internal/application/service/activechatsession"
	"github.com/matfa/api-gateway-websocket/internal/domain/chat/chatevent"
	"github.com/matfa/api-gateway-websocket/internal/domain/chat/room"
	"github.com/matfa/api-gateway-websocket/internal/domain/event"
)

// UseCase is the interface the handler depends on. Same shape as the
// chatjoin/chatleave use cases.
type UseCase interface {
	// Handle runs the full CHAT_TYPING_START flow for one inbound
	// event. Returns silently on validation failure or empty
	// recipient set; the only error surfaced is a transport-level
	// emit failure from the underlying broadcast.
	Handle(ctx context.Context, socketID string, req Request) error
}

// Service is the canonical implementation.
type Service struct {
	activeChat activechatsessionsvc.ActiveChatSessionService
	emit       port.Emitter
}

// NewService wires the use case from its two ports.
func NewService(
	activeChat activechatsessionsvc.ActiveChatSessionService,
	emit port.Emitter,
) *Service {
	return &Service{
		activeChat: activeChat,
		emit:       emit,
	}
}

// placeholderUserID is the hardcoded sender id pending the auth
// session integration. Same TODO style and value as the CHAT_JOIN /
// CHAT_LEAVE placeholders so a single grep finds every site to
// update when auth lands.
//
// TODO(auth): replace placeholderUserID with the value from the
// authenticated socket session.
const placeholderUserID = "test-user"

// Handle runs the full flow:
//
//  1. Validate (and apply MessageType default) → swallow on failure.
//  2. Resolve active users in the chat, excluding the sender so we
//     never echo back to them.
//  3. Short-circuit when no one else is active — empty fan-out.
//  4. Build the per-user personal-room targets via the centralised
//     room namer.
//  5. Broadcast CHAT_TYPING_START to the union of rooms via a single
//     EmitToRooms call (Strategy A — see emitter.go).
//
// socketID is currently unused: the broadcast targets personal rooms
// derived from active users, not the originating socket. Keeping the
// parameter on the contract preserves symmetry with the other
// chat-event use cases and gives a future "exclude origin socket"
// refinement somewhere to land.
func (s *Service) Handle(ctx context.Context, _ string, req Request) error {
	if err := req.Validate(); err != nil {
		// TODO(observability): increment an invalid-payload metric so
		// malformed clients are visible without logging here.
		return nil
	}

	senderID := placeholderUserID

	users, err := s.activeChat.ListActiveUsers(ctx, req.ChatID, senderID)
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

	payload := response.Success(event.ChatTypingStart, chatevent.ChatTypingStartEvent{
		ChatID:      req.ChatID,
		SenderID:    senderID,
		MessageType: req.MessageType,
	})

	return s.emit.EmitToRooms(ctx, rooms, payload)
}
