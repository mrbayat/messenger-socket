// Package chatleave is the application-layer orchestration for the
// CHAT_LEAVE socket event. It composes:
//
//   - PresenceSubscriber       — receiver presence subscription (async)
//   - AsyncRunner              — fire-and-forget background scheduling
//
// CHAT_LEAVE is the symmetric counterpart of CHAT_JOIN. There is no
// ACK and no client-bound emit: the client treats the event as
// fire-and-forget on the wire. Server-side, the use case tears down
// the receiver's presence subscription for the subscriber device.
//
// REMOVED: RoomJoiner / DirectChat room leave — DirectChat rooms were
// never emitted to.
//
// Onion: depends only on application-layer ports/services and domain
// types. Socket.IO types never reach this package.
package chatleave

import (
	"context"

	"socket-gateway-service/internal/application/port"
	presencesubscribersvc "socket-gateway-service/internal/application/service/presencesubscriber"
	"socket-gateway-service/internal/application/socketsession"
	"socket-gateway-service/pkg/logger"
)

// UseCase is the interface the handler depends on. Keeping it as an
// interface lets tests inject a stub without spinning up Socket.IO,
// matching the chatjoin.UseCase shape exactly.
type UseCase interface {
	// Handle runs the full CHAT_LEAVE flow for one inbound event. It
	// MUST NOT block on the cache mutation — the socket goroutine
	// returns as soon as validation completes. The presence
	// Unsubscribe is handed off to AsyncRunner.
	Handle(ctx context.Context, socketID string, req Request) error
}

// Service is the canonical implementation.
type Service struct {
	presence presencesubscribersvc.PresenceSubscriber
	async    port.AsyncRunner
	sessions socketsession.SocketSessionStore
}

// NewService wires the use case from its ports.
func NewService(
	presence presencesubscribersvc.PresenceSubscriber,
	async port.AsyncRunner,
	sessions socketsession.SocketSessionStore,
) *Service {
	return &Service{
		presence: presence,
		async:    async,
		sessions: sessions,
	}
}

// Handle runs the full flow:
//
//  1. Validate → swallow on failure (no ACK; fire-and-forget).
//  2. Schedule the presence Unsubscribe via AsyncRunner (fire-and-forget).
//
// Async teardown — decision: AsyncRunner. The established pattern for
// "Redis cache mutations triggered by socket events that don't gate the
// response" is the bounded worker pool: it enforces TaskTimeout per
// task, drops tasks on queue saturation (backpressure as a drop, not a
// stall), and drains in-flight tasks on shutdown via app.shutdown(). A
// synchronous call would block the Socket.IO goroutine for the Redis
// round-trip without buying any correctness — CHAT_LEAVE has no ACK to
// deliver and no downstream step that depends on the mutation completing
// inline. Mirroring CHAT_JOIN keeps the two paths symmetric.
func (s *Service) Handle(ctx context.Context, socketID string, req Request) error {
	if err := req.Validate(); err != nil {
		return err
	}

	// Identity from the per-socket session store (populated by
	// connect-time auth, validated per-event by the auth middleware). The
	// !ok branch is defensive against the disconnect-cleanup
	// race; treat as fire-and-forget no-op (CHAT_LEAVE has no
	// ACK to emit anyway).
	session, ok := s.sessions.Get(socketID)
	if !ok {
		return nil
	}

	// (DirectChat room leave removed — rooms were never emitted to.)

	// Presence subscription teardown. HDEL the subscriber device
	// from presence:subs:{watchedUserID} on the bounded pool — never
	// blocks CHAT_LEAVE, and the runner's detached context + panic
	// recovery keep a failure isolated from the main flow (logged
	// best-effort). Skipped when receiverId is absent (older clients) so
	// we never issue a HDEL against a malformed key.
	watchedUserID := req.ReceiverID
	subscriberDeviceID := session.DeviceID
	s.async.Run(func(asyncCtx context.Context) {
		if err := s.presence.Unsubscribe(asyncCtx, watchedUserID, subscriberDeviceID); err != nil {
			logger.Warn("chat-leave: presence unsubscribe failed (best-effort)",
				"watched_user_id", watchedUserID,
				"subscriber_device_id", subscriberDeviceID,
				"err", err)
		}
	})

	return nil
}
