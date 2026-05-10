// Package chatjoin is the application-layer orchestration for the
// CHAT_JOIN socket event. It composes:
//
//   - RoomJoiner               — Socket.IO room membership (Phase 16)
//   - PrivacyPolicyService     — last-seen visibility gate (Phase 15)
//   - UserPresenceService      — presence resolution (Phase 12)
//   - ActiveChatSessionService — active-chat tracking (Phase 9, async)
//   - ChatUnreadService        — reset unread (Phase 10, async)
//   - Emitter                  — outbound socket emit (Phase 4)
//   - AsyncRunner              — fire-and-forget background scheduling (Phase 6)
//
// Onion: depends only on application-layer ports/services and domain
// types. Socket.IO types never reach this package.
//
// Architecturally this is the prototype every future chat event
// (CHAT_LEAVE, CHAT_TYPING, CHAT_MESSAGE, ...) will follow.
package chatjoin

import (
	"context"

	"golang.org/x/sync/errgroup"

	"github.com/matfa/api-gateway-websocket/internal/application/port"
	"github.com/matfa/api-gateway-websocket/internal/application/response"
	activechatsessionsvc "github.com/matfa/api-gateway-websocket/internal/application/service/activechatsession"
	chatunreadsvc "github.com/matfa/api-gateway-websocket/internal/application/service/chatunread"
	privacypolicysvc "github.com/matfa/api-gateway-websocket/internal/application/service/privacypolicy"
	userpresencesvc "github.com/matfa/api-gateway-websocket/internal/application/service/userpresence"
	"github.com/matfa/api-gateway-websocket/internal/domain/chat"
	"github.com/matfa/api-gateway-websocket/internal/domain/chat/room"
	"github.com/matfa/api-gateway-websocket/internal/domain/event"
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
	privacy    privacypolicysvc.PrivacyPolicyService
	presence   userpresencesvc.UserPresenceService
	activeChat activechatsessionsvc.ActiveChatSessionService
	chatUnread chatunreadsvc.ChatUnreadService
	emit       port.Emitter
	async      port.AsyncRunner
}

// NewService wires the use case from its seven ports.
func NewService(
	rooms port.RoomJoiner,
	privacy privacypolicysvc.PrivacyPolicyService,
	presence userpresencesvc.UserPresenceService,
	activeChat activechatsessionsvc.ActiveChatSessionService,
	chatUnread chatunreadsvc.ChatUnreadService,
	emit port.Emitter,
	async port.AsyncRunner,
) *Service {
	return &Service{
		rooms:      rooms,
		privacy:    privacy,
		presence:   presence,
		activeChat: activeChat,
		chatUnread: chatUnread,
		emit:       emit,
		async:      async,
	}
}

// placeholderUserID is the hardcoded requester id pending the auth
// session integration. Same TODO style as Phase 6's heartbeat use
// case so a single grep finds every placeholder when auth lands.
const placeholderUserID = "test-user"

// Handle runs the 6-step flow:
//
//  1. Validate → return Error ACK on failure (no I/O).
//  2. Reject GROUP/CHANNEL → Error ACK.
//  3. Join the requester's per-chat room via RoomJoiner.
//  4. Privacy gate: CanViewLastSeen(requester, receiver).
//  5. Presence resolve (only if visibility allowed).
//  6. Emit ACK.
//  7. Schedule Activate ‖ ResetUnread via AsyncRunner (fire-and-forget).
//
// The handler's ctx is used for steps 1-6 (synchronous path); the
// background closure receives a fresh app-scoped ctx from the
// AsyncRunner so it survives the request ctx cancelling on handler
// return.
func (s *Service) Handle(ctx context.Context, socketID string, req Request) error {
	// TODO(phase-X): replace placeholderUserID with the value from the
	// authenticated socket session.
	requesterID := placeholderUserID

	// Step 1 — validate inbound shape.
	if err := req.Validate(); err != nil {
		return s.emitError(ctx, socketID, err.Error())
	}

	// Step 2 — only DIRECT is implemented this phase.
	if req.ChatType != chat.ChatTypeDirect {
		return s.emitError(ctx, socketID, chat.ErrChatTypeNotSupported.Error())
	}

	// Step 3 — join the requester's per-chat room. On failure, stop
	// before paying for the privacy/presence I/O.
	roomName := room.DirectChat(req.ChatID, requesterID)
	if err := s.rooms.Join(ctx, socketID, roomName); err != nil {
		return s.emitError(ctx, socketID, err.Error())
	}

	// Step 4 — privacy gate.
	allowed, err := s.privacy.CanViewLastSeen(ctx, requesterID, req.ReceiverID)
	if err != nil {
		return s.emitError(ctx, socketID, err.Error())
	}

	// Step 5 — presence (only if allowed).
	ackData := chat.ChatJoinAckData{
		ChatID:   req.ChatID,
		UserID:   req.ReceiverID,
		ChatType: req.ChatType,
	}
	if allowed {
		p, err := s.presence.GetUserPresence(ctx, req.ReceiverID)
		if err != nil {
			return s.emitError(ctx, socketID, err.Error())
		}
		ackData.Presence = &chat.ChatJoinPresenceView{
			IsOnline:      p.IsOnline,
			LastSeenAt:    p.LastSeenAt,
			OnlineDevices: p.OnlineDevices,
		}
	}

	// Step 6 — emit ACK to the originating socket. Bytes hit the send
	// buffer here; the WebSocket goroutine is free to return as soon
	// as Step 7 enqueues the background work.
	if err := s.emit.EmitToSocket(ctx, socketID, response.Success(event.ChatJoinAck, ackData)); err != nil {
		return err
	}

	// Step 7 — schedule fire-and-forget background ops. Activate and
	// ResetUnread run concurrently inside the runner's goroutine via
	// errgroup; errors are intentionally discarded for now (a future
	// observability phase wires logging here).
	//
	// Note on concurrency semantics: errgroup.WithContext cancels the
	// sibling on first error — close to but not identical to JS's
	// Promise.allSettled (which always runs both to completion). For
	// fire-and-forget with discarded errors the difference is
	// academic; if exact allSettled semantics matter later, swap to
	// plain errgroup.Group without losing the API shape.
	chatID := req.ChatID
	chatType := req.ChatType
	s.async.Run(func(asyncCtx context.Context) {
		g, gctx := errgroup.WithContext(asyncCtx)
		g.Go(func() error {
			return s.activeChat.Activate(gctx, requesterID, chatID, chatType)
		})
		g.Go(func() error {
			return s.chatUnread.ResetUnread(gctx, requesterID, chatID)
		})
		_ = g.Wait()
	})

	return nil
}

// emitError sends an Error response to the originating socket. Used
// on every fail-fast / orchestration-error path so the client always
// gets a structured CHAT_JOIN_ACK with status=error rather than a
// silent drop.
func (s *Service) emitError(ctx context.Context, socketID, msg string) error {
	return s.emit.EmitToSocket(ctx, socketID,
		response.Error(event.ChatJoinAck, errorPayload{Message: msg}))
}

// errorPayload is the data shape for an error CHAT_JOIN_ACK. Defined
// here (not in the domain) because it's the generic "something went
// wrong" body — there is no domain meaning to it beyond the message.
type errorPayload struct {
	Message string `json:"message"`
}
