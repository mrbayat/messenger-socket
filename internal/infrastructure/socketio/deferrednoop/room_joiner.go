package deferrednoop

import (
	"context"

	"socket-gateway-service/internal/application/port"
	"socket-gateway-service/pkg/logger"
)

// DeferredNoopRoomJoiner is a dead-code-only port.RoomJoiner for the
// calljoin/callleaved TODO(routing) media-room sites. Not a real room
// membership path — see package deferrednoop doc.
type DeferredNoopRoomJoiner struct{}

// NewDeferredNoopRoomJoiner returns the shared dead-code RoomJoiner stub.
func NewDeferredNoopRoomJoiner() *DeferredNoopRoomJoiner {
	return &DeferredNoopRoomJoiner{}
}

var _ port.RoomJoiner = (*DeferredNoopRoomJoiner)(nil)

func (DeferredNoopRoomJoiner) Join(_ context.Context, socketID, roomName string) error {
	logger.Warn("deferrednoop.RoomJoiner.Join invoked — deferred TODO(routing) site still wired to stub; not a real join",
		"socket_id", socketID, "room", roomName)
	return nil
}

func (DeferredNoopRoomJoiner) Leave(_ context.Context, socketID, roomName string) error {
	logger.Warn("deferrednoop.RoomJoiner.Leave invoked — deferred TODO(routing) site still wired to stub; not a real leave",
		"socket_id", socketID, "room", roomName)
	return nil
}

func (DeferredNoopRoomJoiner) EvictAll(_ context.Context, roomName string) error {
	logger.Warn("deferrednoop.RoomJoiner.EvictAll invoked — deferred TODO(routing) site still wired to stub; not a real evict",
		"room", roomName)
	return nil
}
