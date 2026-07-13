// Package deferrednoop provides dead-code-only stand-ins for the deleted
// Socket.IO Emitter / RoomJoiner adapters.
//
// These exist solely so the four step-4 deferred consumers
// (messaging/userpresence, callproduce, callleaved, calljoin) keep
// compiling while their Emit/Join/Leave/EvictAll call sites remain
// commented behind // TODO(routing): ... markers. They are NOT a real
// delivery path.
//
// If any method is actually invoked, something uncommented a deferred
// site without swapping this stub back out for a real implementation —
// that is a bug, so every method logs a warning.
package deferrednoop

import (
	"context"

	"socket-gateway-service/internal/application/port"
	"socket-gateway-service/pkg/logger"
)

// DeferredNoopEmitter is a dead-code-only port.Emitter. Do not use it for
// live delivery — see package doc and the step-4 TODO(routing) markers.
type DeferredNoopEmitter struct{}

// NewDeferredNoopEmitter returns the shared dead-code Emitter stub.
func NewDeferredNoopEmitter() *DeferredNoopEmitter { return &DeferredNoopEmitter{} }

var _ port.Emitter = (*DeferredNoopEmitter)(nil)

func (DeferredNoopEmitter) EmitToSocket(_ context.Context, socketID string, _ any) error {
	logger.Warn("deferrednoop.Emitter.EmitToSocket invoked — deferred TODO(routing) site still wired to stub; not a real emit",
		"socket_id", socketID)
	return nil
}

func (DeferredNoopEmitter) EmitToRoom(_ context.Context, room string, _ any) error {
	logger.Warn("deferrednoop.Emitter.EmitToRoom invoked — deferred TODO(routing) site still wired to stub; not a real emit",
		"room", room)
	return nil
}

func (DeferredNoopEmitter) EmitToRoomExcept(_ context.Context, room, excludeSocketID string, _ any) error {
	logger.Warn("deferrednoop.Emitter.EmitToRoomExcept invoked — deferred TODO(routing) site still wired to stub; not a real emit",
		"room", room, "exclude_socket_id", excludeSocketID)
	return nil
}

func (DeferredNoopEmitter) EmitToRooms(_ context.Context, rooms []string, _ any) error {
	logger.Warn("deferrednoop.Emitter.EmitToRooms invoked — deferred TODO(routing) site still wired to stub; not a real emit",
		"room_count", len(rooms))
	return nil
}

func (DeferredNoopEmitter) EmitToAll(_ context.Context, _ any) error {
	logger.Warn("deferrednoop.Emitter.EmitToAll invoked — deferred TODO(routing) site still wired to stub; not a real emit")
	return nil
}
