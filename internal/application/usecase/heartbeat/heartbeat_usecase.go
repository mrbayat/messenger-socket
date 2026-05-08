// Package heartbeat is the application-layer use case for the HEARTBEAT
// event. Each use case lives in its own package so feature modules stay
// isolated from one another and from transport details.
package heartbeat

import (
	"context"
	"time"

	"github.com/matfa/api-gateway-websocket/internal/application/port"
	"github.com/matfa/api-gateway-websocket/internal/application/response"
	"github.com/matfa/api-gateway-websocket/internal/domain/event"
	"github.com/matfa/api-gateway-websocket/internal/domain/presence"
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
}

// NewUseCase wires the use case from its three ports.
func NewUseCase(
	emit port.Emitter,
	presenceCli port.UserPresenceClient,
	async port.AsyncRunner,
) *UseCase {
	return &UseCase{
		emit:        emit,
		presenceCli: presenceCli,
		async:       async,
	}
}

// Handle runs synchronously on the WebSocket goroutine. Sequence:
//
//	[WS goroutine]  build response → emit ACK → schedule(async) → return
//	[pool worker]   gRPC DeviceHeartbeat call (fire-and-forget)
//
// Fire-and-forget semantics: the gRPC result is intentionally
// discarded. Retry / observability slot in by replacing the AsyncRunner
// implementation, not the use case.
func (u *UseCase) Handle(ctx context.Context, socketID string) error {
	if err := u.emit.EmitToSocket(ctx, socketID,
		response.SuccessEmpty(event.HeartbeatAck)); err != nil {
		return err
	}

	// TODO(phase-7+): replace these placeholder values with fields read
	// from the authenticated socket session (user id from auth claim,
	// device id and session id from connection metadata).
	req := presence.DeviceHeartbeatRequest{
		UserID:      "test-user",
		DeviceID:    "test-device",
		SessionID:   "test-session",
		TimestampMS: time.Now().UnixMilli(),
	}

	cli := u.presenceCli
	u.async.Run(func(ctx context.Context) {
		_, _ = cli.DeviceHeartbeat(ctx, req)
	})
	return nil
}
