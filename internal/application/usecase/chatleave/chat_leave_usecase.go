// Package chatleave is the application-layer orchestration for the
// CHAT_LEAVE socket event. It composes:
//
//   - RoomJoiner               — Socket.IO room membership (Phase 16)
//   - ActiveChatSessionService — active-chat tracking (Phase 18, async)
//   - AsyncRunner              — fire-and-forget background scheduling (Phase 6)
//
// CHAT_LEAVE is the symmetric counterpart of CHAT_JOIN. There is no
// ACK and no client-bound emit: the client treats the event as
// fire-and-forget on the wire. Server-side, the use case drops the
// requester from the per-chat Socket.IO room and tears down the
// user-in-chat membership via the active-chat-session service.
//
// Onion: depends only on application-layer ports/services and domain
// types. Socket.IO types never reach this package.
package chatleave

import (
	"context"

	"github.com/matfa/api-gateway-websocket/internal/application/port"
	activechatsessionsvc "github.com/matfa/api-gateway-websocket/internal/application/service/activechatsession"
	"github.com/matfa/api-gateway-websocket/internal/domain/chat/room"
)

// UseCase is the interface the handler depends on. Keeping it as an
// interface lets tests inject a stub without spinning up Socket.IO,
// matching the chatjoin.UseCase shape exactly.
type UseCase interface {
	// Handle runs the full CHAT_LEAVE flow for one inbound event. It
	// MUST NOT block on the cache mutation — the socket goroutine
	// returns as soon as the room leave is on the local broadcast
	// path. The Deactivate call is handed off to AsyncRunner.
	Handle(ctx context.Context, socketID string, req Request) error
}

// Service is the canonical implementation.
type Service struct {
	rooms      port.RoomJoiner
	activeChat activechatsessionsvc.ActiveChatSessionService
	async      port.AsyncRunner
}

// NewService wires the use case from its three ports.
func NewService(
	rooms port.RoomJoiner,
	activeChat activechatsessionsvc.ActiveChatSessionService,
	async port.AsyncRunner,
) *Service {
	return &Service{
		rooms:      rooms,
		activeChat: activeChat,
		async:      async,
	}
}

// placeholderUserID is the hardcoded requester id pending the auth
// session integration. Same TODO style and value as the CHAT_JOIN
// placeholder so a single grep finds every site to update when auth
// lands.
//
// TODO(auth): replace placeholderUserID with the value from the
// authenticated socket session.
const placeholderUserID = "test-user"

// placeholderDeviceID is the hardcoded device id pending the auth
// session integration. Phase 18 added device id as a first-class
// active-chat-session input.
//
// TODO(auth): replace placeholderDeviceID with the value from the
// authenticated socket session.
const placeholderDeviceID = "test-device"

// Handle runs the full flow:
//
//  1. Validate → swallow on failure (no ACK; fire-and-forget).
//  2. Leave the requester's per-chat room via RoomJoiner.
//  3. Schedule Deactivate via AsyncRunner (fire-and-forget).
//
// Sync vs. async deactivation — decision: AsyncRunner (choice B).
// CHAT_JOIN's symmetric Activate runs through AsyncRunner because the
// established pattern for "Redis cache mutations triggered by socket
// events that don't gate the response" is the bounded worker pool: it
// already enforces TaskTimeout per task, drops tasks on queue
// saturation (backpressure as a drop, not a stall), and drains
// in-flight tasks on shutdown via app.shutdown(). A synchronous
// `context.WithTimeout` call would block the Socket.IO goroutine for
// the Redis round-trip without buying any correctness — CHAT_LEAVE
// has no ACK to deliver and no downstream step that depends on the
// mutation completing inline. Mirroring CHAT_JOIN keeps the two paths
// symmetric and the latency budget consistent.
func (s *Service) Handle(ctx context.Context, socketID string, req Request) error {
	if err := req.Validate(); err != nil {
		return err
	}

	requesterID := placeholderUserID

	// Room leave is in-process and synchronous at the Socket.IO layer
	// (the underlying SocketsLeave routes through the Redis adapter
	// for cluster propagation but does not block the caller). Errors
	// are returned to the handler, which discards them — the client
	// has already moved on.
	roomName := room.DirectChat(req.ChatID, requesterID)
	if err := s.rooms.Leave(ctx, socketID, roomName); err != nil {
		return err
	}

	// Schedule the cache mutation on the bounded pool. Captured
	// values are immutable strings, so no race on the closure.
	chatID := req.ChatID
	s.async.Run(func(asyncCtx context.Context) {
		_ = s.activeChat.Deactivate(asyncCtx, requesterID, chatID, placeholderDeviceID)
	})

	return nil
}
