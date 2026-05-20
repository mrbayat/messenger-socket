// Package heartbeat is the application-layer use case for the HEARTBEAT
// event. Each use case lives in its own package so feature modules stay
// isolated from one another and from transport details.
package heartbeat

import (
	"context"
	"time"

	"socket-gateway-service/internal/application/port"
	"socket-gateway-service/internal/application/response"
	"socket-gateway-service/internal/application/socketsession"
	"socket-gateway-service/internal/domain/event"
	"socket-gateway-service/internal/domain/presence"
	"socket-gateway-service/pkg/logger"
)

// UseCase orchestrates the application-level HEARTBEAT flow:
//  1. Build the standard HEARTBEAT_ACK response (response builder).
//  2. Emit it on the originating socket — synchronous, in-memory; this
//     is the fast path the client perceives.
//  3. Hand off the user-presence DeviceHeartbeat gRPC call to the
//     AsyncRunner — non-blocking; the WebSocket goroutine returns
//     immediately and the gRPC peer's latency never touches the WS path.
//
// Dependencies are all narrow application-layer ports — no gRPC,
// Socket.IO, or goroutine plumbing leaks in.
type UseCase struct {
	emit        port.Emitter
	presenceCli port.UserPresenceClient
	async       port.AsyncRunner
	sessions    socketsession.SocketSessionStore
}

// NewUseCase wires the use case from its dependencies. The session
// store supplies the authenticated UserID / DeviceID / SessionID that
// identify which device is heartbeating — those values flow into the
// gRPC DeviceHeartbeatRequest so the presence service can refresh
// the right key, not a placeholder.
func NewUseCase(
	emit port.Emitter,
	presenceCli port.UserPresenceClient,
	async port.AsyncRunner,
	sessions socketsession.SocketSessionStore,
) *UseCase {
	return &UseCase{
		emit:        emit,
		presenceCli: presenceCli,
		async:       async,
		sessions:    sessions,
	}
}

// Handle runs synchronously on the WebSocket goroutine. Sequence:
//
//	[WS goroutine]  emit ACK → resolve session → schedule(async) → return
//	[pool worker]   gRPC DeviceHeartbeat call (fire-and-forget)
//
// Fire-and-forget semantics: the gRPC result is intentionally
// discarded. Retry / observability slot in by replacing the AsyncRunner
// implementation, not the use case.
//
// Session capture is SYNCHRONOUS (before the runner submission) so the
// closure works with already-resolved local values. Doing the lookup
// inside the closure would race against the disconnect-handler's
// SocketSessionStore.Delete: a heartbeat that arrives, queues, then
// the socket disconnects, then the worker picks up the task — the
// in-closure Get would return (zero, false) and a legitimate heartbeat
// would silently lose its tracking. Capturing into locals up-front
// eliminates that window.
//
// Defensive (!ok) branch: the auth middleware (s.Use in the socketio
// installer) guarantees a session is present for every event except
// the IDENTIFY bypass; HEARTBEAT is gated. A missing session here is a
// shouldn't-happen state — we still emit the ACK so the client's
// keep-alive isn't broken, but skip the gRPC call rather than send
// empty IDs to the presence service.
//
// The closure receives taskCtx from the runner — a fresh,
// background-derived context with the runner's configured per-task
// timeout. The handler's ctx (parameter below) is NOT captured into
// the closure: it dies the moment Handle returns, which would cancel
// the gRPC call before it leaves the worker.
func (u *UseCase) Handle(ctx context.Context, socketID string) error {
	if err := u.emit.EmitToSocket(ctx, socketID,
		response.SuccessEmpty(event.HeartbeatAck)); err != nil {
		return err
	}

	session, ok := u.sessions.Get(socketID)
	if !ok {
		// TODO(observability): increment a "heartbeat_session_missing"
		// counter. Auth-gated handler with no session is a bug — any
		// non-zero rate signals a middleware / lifecycle drift.
		logger.Warn("heartbeat: missing session", "socket_id", socketID)
		return nil
	}

	// Capture session fields into locals BEFORE submitting to the
	// runner. The closure references these locals, not u.sessions —
	// even if the socket disconnects and the store entry is deleted
	// between now and the worker picking up the task, the captured
	// values stay valid (Go string immutability).
	userID := session.UserID
	deviceID := session.DeviceID
	sessionID := session.SessionID
	timestampMS := time.Now().UnixMilli()

	cli := u.presenceCli
	u.async.Run(func(taskCtx context.Context) {
		req := presence.DeviceHeartbeatRequest{
			UserID:      userID,
			DeviceID:    deviceID,
			SessionID:   sessionID,
			TimestampMS: timestampMS,
		}
		if _, err := cli.DeviceHeartbeat(taskCtx, req); err != nil {
			// TODO(observability): structured log + metric (user,
			// device, gRPC code). Best-effort: swallowed here, the
			// next heartbeat IS the retry.
			logger.Warn("heartbeat: gRPC failed",
				"user_id", userID, "device_id", deviceID, "err", err)
		}
	})
	return nil
}
