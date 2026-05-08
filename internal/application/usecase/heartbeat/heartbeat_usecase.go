// Package heartbeat is the application-layer use case for the HEARTBEAT
// event. Each use case lives in its own package so feature modules stay
// isolated from one another and from transport details.
package heartbeat

import (
	"context"

	"github.com/matfa/api-gateway-websocket/internal/application/port"
	"github.com/matfa/api-gateway-websocket/internal/application/response"
	"github.com/matfa/api-gateway-websocket/internal/domain/event"
)

// UseCase handles the application-level HEARTBEAT event by replying with
// HEARTBEAT_ACK on the originating socket. It depends only on the narrow
// Emitter port — the Socket.IO server type never reaches this layer.
//
// Note: this is independent of Engine.IO's transport-level ping/pong,
// which the Socket.IO library handles automatically.
type UseCase struct {
	emit port.Emitter
}

// NewUseCase wires the use case from its single dependency.
func NewUseCase(emit port.Emitter) *UseCase {
	return &UseCase{emit: emit}
}

// Handle replies with HEARTBEAT_ACK targeted at the originating socket
// only — never broadcast. The Socket.IO frame is emitted on the fixed
// "message" channel; the real event type rides inside the payload.
func (u *UseCase) Handle(ctx context.Context, socketID string) error {
	return u.emit.EmitToSocket(ctx, socketID, response.SuccessEmpty(event.HeartbeatAck))
}
