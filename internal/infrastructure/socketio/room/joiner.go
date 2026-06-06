// Package room contains the concrete RoomJoiner backed by the
// Socket.IO server. Socket.IO maintains a per-socket room keyed on
// socket id by default, so "join socket X to room R" is expressed as
// "broadcast-operator(target = socket-id room) → SocketsJoin(R)" — a
// single library call that works locally and routes through the
// Redis adapter for cluster delivery.
package room

import (
	"context"

	"github.com/zishang520/socket.io/v2/socket"
)

// Joiner implements port.RoomJoiner on top of a *socket.Server. All
// operations target the default namespace ("/"); cluster-wide
// delivery is handled by the Phase 4 Redis adapter without needing
// any code here.
type Joiner struct {
	io *socket.Server
}

// New wraps the running Socket.IO server.
func New(io *socket.Server) *Joiner {
	return &Joiner{io: io}
}

// Join makes the socket identified by socketID a member of roomName.
// Single library call; ctx is part of the contract for future
// observability hooks but the underlying SocketsJoin is in-process
// and synchronous.
func (j *Joiner) Join(_ context.Context, socketID, roomName string) error {
	if socketID == "" {
		return ErrEmptySocketID
	}
	if roomName == "" {
		return ErrEmptyRoomName
	}
	j.io.Of("/", nil).
		In(socket.Room(socketID)).
		SocketsJoin(socket.Room(roomName))
	return nil
}

// Leave drops the socket identified by socketID from roomName. The
// dual of Join — same shape, same broadcast-operator routing, same
// no-op semantics if the socket was not in the room (the underlying
// SocketsLeave is idempotent at the library level).
func (j *Joiner) Leave(_ context.Context, socketID, roomName string) error {
	if socketID == "" {
		return ErrEmptySocketID
	}
	if roomName == "" {
		return ErrEmptyRoomName
	}
	j.io.Of("/", nil).
		In(socket.Room(socketID)).
		SocketsLeave(socket.Room(roomName))
	return nil
}

// EvictAll removes every socket currently in roomName from that room.
// Unlike Leave (which targets a single socket-id room), the broadcast
// operator targets the ROOM itself — every member is made to leave it.
// Idempotent at the library level if the room is empty/absent.
func (j *Joiner) EvictAll(_ context.Context, roomName string) error {
	if roomName == "" {
		return ErrEmptyRoomName
	}
	j.io.Of("/", nil).
		In(socket.Room(roomName)).
		SocketsLeave(socket.Room(roomName))
	return nil
}
