// Package chatjoin is the application-layer orchestration for the
// CHAT_JOIN socket event. It composes:
//
//   - RoomJoiner               — Socket.IO room membership (Phase 16)
//   - PresenceResolver         — privacy-aware presence view (Phase 17)
//   - ActiveChatSessionService — active-chat tracking (Phase 9, async)
//   - ChatUnreadService        — reset unread (Phase 10, async)
//   - Emitter                  — outbound socket emit (Phase 4)
//   - AsyncRunner              — fire-and-forget background scheduling (Phase 6)
//
// Phase 17 pulled the inline "CanViewLastSeen + GetUserPresence + map"
// block out of this use case and into the shared PresenceResolver, so
// every presence-aware event now reuses one implementation. The
// payload's presence field is presence.ResolvedPresence directly —
// hidden shape on deny / failure.
//
// Onion: depends only on application-layer ports/services and domain
// types. Socket.IO types never reach this package.
package chatjoin

import (
	"context"

	"golang.org/x/sync/errgroup"

	"github.com/matfa/api-gateway-websocket/internal/application/port"
	"github.com/matfa/api-gateway-websocket/internal/application/response"
	activechatsessionsvc "github.com/matfa/api-gateway-websocket/internal/application/service/activechatsession"
	chatunreadsvc "github.com/matfa/api-gateway-websocket/internal/application/service/chatunread"
	presenceresolversvc "github.com/matfa/api-gateway-websocket/internal/application/service/presenceresolver"
	"github.com/matfa/api-gateway-websocket/internal/domain/chat"
	"github.com/matfa/api-gateway-websocket/internal/domain/chat/chatevent"
	"github.com/matfa/api-gateway-websocket/internal/domain/chat/room"
	"github.com/matfa/api-gateway-websocket/internal/domain/event"
	domainsocketio "github.com/matfa/api-gateway-websocket/internal/domain/socketio"
)

// UseCase is the interface the handler depends on. Keeping it as an
// interface lets tests inject a stub without spinning up Socket.IO.
type UseCase interface {
	// Handle runs the full CHAT_JOIN flow for one inbound event,
	// emitting CHAT_JOIN_ACK to the originating socket and scheduling
	// fire-and-forget background work. It MUST NOT block on the
	// background ops — the WebSocket goroutine returns as soon as the
	// ACK is on the send buffer.
	Handle(ctx context.Context, socketID string, req Request) error
}

// Service is the canonical implementation.
type Service struct {
	rooms      port.RoomJoiner
	resolver   presenceresolversvc.PresenceResolver
	activeChat activechatsessionsvc.ActiveChatSessionService
	chatUnread chatunreadsvc.ChatUnreadService
	emit       port.Emitter
	async      port.AsyncRunner
	errors     domainsocketio.SocketErrorResponder
}

// NewService wires the use case from its seven ports.
func NewService(
	rooms port.RoomJoiner,
	resolver presenceresolversvc.PresenceResolver,
	activeChat activechatsessionsvc.ActiveChatSessionService,
	chatUnread chatunreadsvc.ChatUnreadService,
	emit port.Emitter,
	async port.AsyncRunner,
	errors domainsocketio.SocketErrorResponder,
) *Service {
	return &Service{
		rooms:      rooms,
		resolver:   resolver,
		activeChat: activeChat,
		chatUnread: chatUnread,
		emit:       emit,
		async:      async,
		errors:     errors,
	}
}

// placeholderUserID is the hardcoded requester id pending the auth
// session integration. Same TODO style as Phase 6's heartbeat use
// case so a single grep finds every placeholder when auth lands.
const placeholderUserID = "test-user"

// placeholderDeviceID is the hardcoded device id pending the auth
// session integration. Phase 18 added device id as a first-class
// active-chat-session input; until the authenticated socket session
// carries it, a single placeholder stands in. Same TODO style as
// placeholderUserID so one grep surfaces every site to update.
const placeholderDeviceID = "test-device"

// Handle runs the full flow:
//
//	1. Validate → return Error ACK on failure (no I/O).
//	2. Reject GROUP/CHANNEL → Error ACK.
//	3. Join the requester's per-chat room via RoomJoiner.
//	4. Resolve privacy-gated presence via PresenceResolver
//	   (replaces the Phase 16 inline CanViewLastSeen + GetUserPresence
//	    + map block; one call now).
//	5. Emit ACK with the resolved view (hidden shape on deny / failure).
//	6. Schedule Activate ‖ ResetUnread via AsyncRunner (fire-and-forget).
func (s *Service) Handle(ctx context.Context, socketID string, req Request) error {
	// TODO(phase-X): replace placeholderUserID with the value from the
	// authenticated socket session.
	requesterID := placeholderUserID

	// Validation failures are CLIENT-side bugs → BAD_REQUEST. The
	// validator's err carries the per-field reason for server-side
	// observability but never reaches the wire.
	//
	// TODO(observability): log err at INFO with the event name and
	// socket id; the wire response stays minimal.
	if err := req.Validate(); err != nil {
		_ = err
		return s.errors.EmitBadRequest(ctx, socketID)
	}

	// Unsupported chat type is also a CLIENT-side bug — they sent a
	// chat type this gateway does not handle → BAD_REQUEST.
	if req.ChatType != chat.ChatTypeDirect {
		return s.errors.EmitBadRequest(ctx, socketID)
	}

	// Room-join failures are INFRASTRUCTURE-side (Socket.IO adapter
	// or its Redis backend) → INTERNAL_SERVER_ERROR. The client
	// retries; no detail leaks.
	roomName := room.DirectChat(req.ChatID, requesterID)
	if err := s.rooms.Join(ctx, socketID, roomName); err != nil {
		// TODO(observability): log err here.
		_ = err
		return s.errors.EmitInternalError(ctx, socketID)
	}

	// Phase 17 — single call replaces the Phase 16 four-step inline
	// block. The resolver returns the hidden shape on visibility
	// deny / downstream errors with err == nil; the only error this
	// surfaces is input-validation, which req.Validate already
	// prevented. Reaching here means a gRPC / resolver internal
	// failure → INTERNAL_SERVER_ERROR.
	resolved, err := s.resolver.Resolve(ctx, requesterID, req.ReceiverID)
	if err != nil {
		// TODO(observability): log err here.
		_ = err
		return s.errors.EmitInternalError(ctx, socketID)
	}

	ackData := chatevent.ChatJoinAckData{
		ChatID:   req.ChatID,
		UserID:   req.ReceiverID,
		ChatType: req.ChatType,
		Presence: resolved,
	}

	if err := s.emit.EmitToSocket(ctx, socketID, response.Success(event.ChatJoinAck, ackData)); err != nil {
		return err
	}

	// Schedule fire-and-forget background ops. Activate and
	// ResetUnread run concurrently inside the runner's goroutine via
	// errgroup; errors are intentionally discarded for now (a future
	// observability phase wires logging here).
	//
	// Phase 18: Activate takes deviceID instead of chatType — the
	// storage layer is now chat-type agnostic, and the DIRECT-only
	// gate above already discharged the chat-type concern.
	chatID := req.ChatID
	s.async.Run(func(asyncCtx context.Context) {
		g, gctx := errgroup.WithContext(asyncCtx)
		g.Go(func() error {
			return s.activeChat.Activate(gctx, requesterID, chatID, placeholderDeviceID)
		})
		g.Go(func() error {
			return s.chatUnread.ResetUnread(gctx, requesterID, chatID)
		})
		_ = g.Wait()
	})

	return nil
}

