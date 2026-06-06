package socketio

import (
	"context"
	"errors"
	"fmt"

	"github.com/zishang520/socket.io/v2/socket"

	"socket-gateway-service/internal/domain/event"
)

// Emitter is the Socket.IO-backed concrete implementation of the
// application's Emitter port. Every outbound frame is emitted on the
// fixed Socket.IO event-name event.MessageChannel ("message"); the real
// event type lives inside the payload (ResponsePayload.Event).
//
// Dispatch goes through the default namespace ("/"), letting the
// library's adapter (in-memory locally, Redis cluster-wide) handle
// fan-out.
type Emitter struct {
	io *socket.Server
}

// NewEmitter wraps the running Socket.IO server.
func NewEmitter(io *socket.Server) *Emitter {
	return &Emitter{io: io}
}

// EmitToSocket delivers payload to a single socket id. The lookup goes
// through the namespace's broadcast operator with a target socket-id
// room — Socket.IO maintains a room per socket id by default, so this
// is the canonical way to address a single client and works
// transparently across cluster nodes via the Redis adapter.
func (e *Emitter) EmitToSocket(_ context.Context, socketID string, payload any) error {
	if socketID == "" {
		return errors.New("emitter: empty socket id")
	}
	if err := e.defaultNamespace().To(socket.Room(socketID)).Emit(event.MessageChannel, payload); err != nil {
		return fmt.Errorf("emitter: emit to socket %s: %w", socketID, err)
	}
	return nil
}

// EmitToRoom delivers payload to every socket in the named room.
func (e *Emitter) EmitToRoom(_ context.Context, room string, payload any) error {
	if room == "" {
		return errors.New("emitter: empty room")
	}
	if err := e.defaultNamespace().To(socket.Room(room)).Emit(event.MessageChannel, payload); err != nil {
		return fmt.Errorf("emitter: emit to room %s: %w", room, err)
	}
	return nil
}

// EmitToRoomExcept delivers payload to every socket in the named room
// except excludeSocketID. Socket.IO maintains a room per socket id, so
// excluding a socket is an Except on its id-room. An empty
// excludeSocketID degrades to a plain room emit.
func (e *Emitter) EmitToRoomExcept(_ context.Context, room, excludeSocketID string, payload any) error {
	if room == "" {
		return errors.New("emitter: empty room")
	}
	op := e.defaultNamespace().To(socket.Room(room))
	if excludeSocketID != "" {
		op = op.Except(socket.Room(excludeSocketID))
	}
	if err := op.Emit(event.MessageChannel, payload); err != nil {
		return fmt.Errorf("emitter: emit to room %s except %s: %w", room, excludeSocketID, err)
	}
	return nil
}

// EmitToRooms delivers payload to the union of the named rooms in a
// single underlying Socket.IO broadcast.
//
// Implementation note (Strategy A from the typing-indicator spec):
// the library's BroadcastOperator.To(...Room) is variadic
// (zishang520/socket.io/v2 socket/broadcast-operator.go:67), so one
// .To(rooms...).Emit(channel, payload) call:
//   - marshals the payload exactly ONCE,
//   - issues a single adapter publish (one Redis PUBLISH under the
//     clustered Redis adapter),
//   - lets the adapter handle the room-union fan-out internally.
//
// Per-room looping (.To(r).Emit(...) ×N) is forbidden — it produces
// N marshals and N adapter calls for no gain.
func (e *Emitter) EmitToRooms(_ context.Context, rooms []string, payload any) error {
	if len(rooms) == 0 {
		return nil
	}
	targets := make([]socket.Room, len(rooms))
	for i, r := range rooms {
		if r == "" {
			return errors.New("emitter: empty room in rooms slice")
		}
		targets[i] = socket.Room(r)
	}
	if err := e.defaultNamespace().To(targets...).Emit(event.MessageChannel, payload); err != nil {
		return fmt.Errorf("emitter: emit to %d rooms: %w", len(rooms), err)
	}
	return nil
}

// EmitToAll delivers payload to every connected socket.
func (e *Emitter) EmitToAll(_ context.Context, payload any) error {
	if err := e.defaultNamespace().Emit(event.MessageChannel, payload); err != nil {
		return fmt.Errorf("emitter: emit-all: %w", err)
	}
	return nil
}

// defaultNamespace returns the "/" namespace, where every connection
// lands by default. Custom namespaces are not part of Phase 4 and would
// be a separate Emitter method when introduced.
func (e *Emitter) defaultNamespace() socket.Namespace {
	return e.io.Of("/", nil)
}
