// Package devicesync is the domain layer for Phase 3 of the
// device-event substrate — offline recovery and deterministic
// replay. Defines the per-device runtime state machine and the
// buffered-event shape the substrate's dispatcher holds during a
// sync window.
//
// Pure Go — no infrastructure imports.
//
// The Phase 3 flow at a glance:
//
//  1. Client connects + sends IDENTIFY with lastDeviceEventSeq.
//  2. Server compares to currentDeviceSeq (Redis INCR cursor):
//     - currentDeviceSeq ≤ lastDeviceEventSeq → state stays NORMAL.
//     - currentDeviceSeq >  lastDeviceEventSeq → state flips to
//       SYNCING and the server emits the first DeviceEventBatch.
//  3. During SYNCING the substrate's EventDispatcher BUFFERS any
//     new realtime emit to this device instead of sending it to the
//     socket. Persistence (Kafka → Cassandra) still happens — only
//     the wire emit is held.
//  4. Client drives pagination via DeviceSyncNext until the server
//     responds with hasMore=false.
//  5. On sync completion: drain the buffer with strict-greater
//     filter (seq > lastReplayedSeq), sort ASC, emit each event in
//     order, then transition back to NORMAL. Realtime emit resumes.
package devicesync

// DeviceConnectionState is the per-device runtime mode the
// EventDispatcher consults to decide emit-vs-buffer. Only two
// states by design — no PENDING, no DRAINING, no half-states.
// The state machine is intentionally small so the dispatcher's
// per-device decision is a single equality check.
type DeviceConnectionState string

const (
	// StateNormal — the default. Realtime emits go straight to the
	// device's socket room. New devices start here; devices fall
	// back here after sync completes.
	StateNormal DeviceConnectionState = "NORMAL"

	// StateSyncing — replay in progress. Realtime emits are
	// transformed-and-buffered (not sent on the wire). The buffer
	// drains when the client signals sync completion via
	// hasMore=false on the final DeviceEventBatch.
	StateSyncing DeviceConnectionState = "SYNCING"
)

// BufferedEvent is one realtime event held during SYNCING for
// flush at sync-complete time. The substrate's transformer ran at
// dispatch time and produced WirePayload; we capture the
// transformer's OUTPUT (not its inputs) so flush is a pure emit —
// no transformer re-invocation at flush time, no temporal coupling
// between buffer-fill and buffer-drain.
//
// DeviceSeq is the per-device monotonic seq the substrate
// allocated for this event. Used for two things at flush:
//
//   - Strict-greater filter (skip events with seq ≤ lastSyncedSeq;
//     those are already in the replay path).
//   - ASC sort (deterministic flush order regardless of insertion
//     order — cross-event-type dispatches can interleave).
//
// WireEventName is the Socket.IO event name the transformer's
// wire shape carries (e.g., "DIRECT_MESSAGE_DELIVERED"). The
// substrate emits on the project-standard "message" channel; the
// event name lives inside the WirePayload's `event` field. Stored
// here for symmetric flush — though in practice the project's
// emitter takes the wire payload only.
//
// CreatedAt is Unix-ms at substrate dispatch time. Observability
// only; flush does not key on it.
type BufferedEvent struct {
	DeviceSeq     int64
	WireEventName string
	WirePayload   any
	CreatedAt     int64
}

// RuntimeState is the per-device runtime record. Held by the
// DeviceSyncSessionManager for the lifetime of an authenticated
// socket connection. Disposed on disconnect.
//
// Memory footprint: one struct per active socket, plus the buffer
// during SYNCING windows (typically seconds for normal
// reconnect-after-blip; longer for catastrophic backlog).
//
// SocketID is stored alongside DeviceID so the sync-complete flush
// can route to the originating socket via port.Emitter.EmitToSocket
// (the dispatcher's normal path is via deviceRoom; for flush we
// have a direct socketID at hand and prefer it).
type RuntimeState struct {
	State          DeviceConnectionState
	SocketID       string
	RealtimeBuffer []BufferedEvent

	// LastSyncedSeq tracks the highest device_seq the replay path
	// has confirmed delivered to the client. Used at sync-complete
	// to filter the buffer: only events with deviceSeq >
	// LastSyncedSeq are flushed (strict-greater — events at exactly
	// LastSyncedSeq were already in the replay's last batch).
	//
	// Mutated when:
	//   - IDENTIFY sees a sync requirement → initialized to the
	//     client-supplied lastDeviceEventSeq.
	//   - Each DeviceEventBatch is emitted → updated to the batch's
	//     nextSeq (the highest seq in the batch).
	LastSyncedSeq int64
}
