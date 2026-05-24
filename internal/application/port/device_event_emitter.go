package port

import "context"

// DeviceEventEmitter is a SEPARATE emitter port for the device-event
// dispatch substrate. It pins the Socket.IO channel name to
// "device:event" — distinct from the established port.Emitter which
// pins channel "message" for the legacy {event, status, data} envelope.
//
// WHY a separate port instead of extending Emitter:
//
//   - port.Emitter's contract is intentionally narrow: every frame
//     uses channel "message" and a response.ResponsePayload envelope.
//     Adding a channel-name parameter to it would break that
//     structural enforcement and let any caller pick any channel.
//
//   - The device-event substrate is the SOLE caller for the new
//     channel. Its envelope shape (device_seq + event_type + payload
//     + metadata + created_at) is also distinct. A separate port
//     keeps both contracts narrow.
//
// CONTRACT: every frame is emitted on the fixed Socket.IO channel
// "device:event" (see deviceevent.SocketEventName). The envelope
// shape is fixed by deviceevent.DeviceEvent. The dispatcher is the
// only caller; no business code reaches this port directly.
type DeviceEventEmitter interface {
	// EmitToRoom delivers envelope to every socket currently joined
	// to the named room. For the Phase 1 dispatcher, the room is
	// always deviceevent.DeviceRoom(deviceID).
	//
	// Offline behavior: emits to an empty room are silent no-ops at
	// the adapter level — Phase 1's "intentionally dropped" semantics
	// for offline devices manifests here.
	//
	// Multi-node behavior: the Socket.IO Redis Adapter routes the
	// emit across cluster nodes; the device may be connected to any
	// node and still receive the frame.
	EmitToRoom(ctx context.Context, room string, envelope any) error
}
