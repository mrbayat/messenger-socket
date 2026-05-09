package port

import "context"

// RoomJoiner abstracts "make socket S a member of room R" so the
// application layer never sees Socket.IO types. The use case takes a
// socket id and a room name (built by the centralised namer in
// internal/domain/chat/room) and the concrete adapter looks up the
// socket on the server and joins it.
//
// Single-method port (per ISP): use cases that only need to add a
// socket to a room don't see the Leave / Disconnect / Emit surface.
type RoomJoiner interface {
	Join(ctx context.Context, socketID, roomName string) error
}
