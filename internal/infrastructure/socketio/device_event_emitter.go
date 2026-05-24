package socketio

import (
	"context"
	"errors"
	"fmt"

	"github.com/zishang520/socket.io/v2/socket"

	"socket-gateway-service/internal/domain/deviceevent"
)

// DeviceEventEmitter is the Socket.IO-backed concrete implementation
// of port.DeviceEventEmitter. Sibling of the existing Emitter — same
// default-namespace + broadcast-operator path — and now pins the
// SAME channel name (deviceevent.SocketEventName = "message" =
// event.MessageChannel).
//
// A separate emitter type is kept (rather than reusing port.Emitter)
// because the substrate may evolve a distinct channel in a future
// phase; today the two emitters dispatch to the same Socket.IO
// channel but with different envelope shapes:
//
//   - port.Emitter: legacy {event, status, data} wire shape.
//   - port.DeviceEventEmitter: also legacy {event, status, data}
//     wire shape (wrapped at the dispatcher level via
//     response.Success), with the substrate's full envelope
//     (device_seq, event_type, payload, metadata, created_at) inside
//     `data`.
//
// Dispatch goes through the default namespace ("/"); the Socket.IO
// Redis Adapter handles cluster-wide fan-out automatically.
type DeviceEventEmitter struct {
	io *socket.Server
}

// NewDeviceEventEmitter wraps the running Socket.IO server.
// Constructor shape matches NewEmitter so Wire can register both
// uniformly.
func NewDeviceEventEmitter(io *socket.Server) *DeviceEventEmitter {
	return &DeviceEventEmitter{io: io}
}

// EmitToRoom delivers envelope to every socket in the named room on
// the fixed deviceevent.SocketEventName channel. Used exclusively by
// the device-event dispatcher; the room is always
// deviceevent.DeviceRoom(deviceID).
//
// Offline behavior: emits to an empty room are silent no-ops at the
// adapter level — Phase 1's "intentionally dropped" semantics for
// offline devices manifests here. No persistence, no queue, no
// fallback.
func (e *DeviceEventEmitter) EmitToRoom(_ context.Context, room string, envelope any) error {
	if room == "" {
		return errors.New("device-event-emitter: empty room")
	}
	if err := e.defaultNamespace().To(socket.Room(room)).Emit(deviceevent.SocketEventName, envelope); err != nil {
		return fmt.Errorf("device-event-emitter: emit to room %s: %w", room, err)
	}
	return nil
}

// defaultNamespace returns the "/" namespace — same convention as the
// sibling Emitter. Co-located rather than shared to keep the two
// emitters' surfaces independent (one could add namespace overrides
// without disturbing the other).
func (e *DeviceEventEmitter) defaultNamespace() socket.Namespace {
	return e.io.Of("/", nil)
}
