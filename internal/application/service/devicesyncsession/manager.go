// Package devicesyncsession is the in-memory per-device runtime
// state store for Phase 3 of the device-event substrate. The
// EventDispatcher consults it on every dispatch to decide
// emit-vs-buffer; the DeviceSyncService mutates it across the
// IDENTIFY/DEVICE_SYNC_NEXT sync lifecycle; the disconnect handler
// disposes the record at session-end.
//
// Memory bound: one record per active device on THIS node. The
// buffer inside each record grows during the SYNCING window and
// drains at sync completion. Single-node by design — cross-node
// state coordination is explicitly out of Phase 3 scope (see the
// dispatcher's multi-node trade-off comment).
//
// Thread-safety: a sync.RWMutex protects the map. Per-record
// mutations (state flip, buffer append/drain) are guarded by the
// SAME lock — there is no separate per-record mutex. The window
// where any single Manager method holds the lock is short
// (in-memory map operations + small slice copies); contention
// across devices is not expected to be a bottleneck at the
// project's scale.
//
// CRITICAL CONCURRENCY INVARIANT: AppendToBuffer and the
// dispatcher's state read-then-act path are NOT atomic across each
// other by design. The dispatcher does:
//
//	state := manager.Get(deviceID)       // RLock, read, RUnlock
//	if state == SYNCING { manager.AppendToBuffer(...) } // separate Lock
//
// A state transition could happen between Get and AppendToBuffer
// (rare; a sync just completed). The buffer-append in that window
// would land in a freshly-cleared buffer — harmless (the event
// gets buffered + persisted; the state is NORMAL so it never
// flushes; the next sync would replay it from Cassandra). The
// alternative — a single locked "decide-and-act" primitive — would
// require exposing the dispatcher's transformer invocation under
// the lock, which is more invasive. The current shape is
// pragmatic.
package devicesyncsession

import (
	"sort"
	"sync"

	"socket-gateway-service/internal/domain/devicesync"
	"socket-gateway-service/pkg/logger"
)

// Manager holds per-device RuntimeState. Keyed by deviceID — the
// dispatcher's primary lookup key (the dispatcher receives
// deviceIDs in its DispatchToDevices call site; socketID is not
// in scope at the dispatcher layer).
//
// The IDENTIFY handler INITIALIZES a record at sync-handoff
// (knowing the deviceID from the resolved session); the
// disconnect handler DISPOSES it (resolving deviceID from the
// session before sessionStore.Delete). Records that outlive the
// connection are a leak — the disconnect chain MUST run dispose.
type Manager struct {
	mu          sync.RWMutex
	byDeviceID  map[string]*devicesync.RuntimeState
}

// NewManager constructs an empty Manager.
func NewManager() *Manager {
	return &Manager{
		byDeviceID: make(map[string]*devicesync.RuntimeState),
	}
}

// Initialize creates a fresh RuntimeState for a device at IDENTIFY
// handoff time. Overwrites any pre-existing record for the same
// deviceID (e.g., reconnect-during-prior-sync) — the prior
// session's runtime state is no longer relevant; the new client
// connection is the source of truth.
//
// SocketID is recorded so sync-complete flush can route to the
// originating socket directly (avoiding a deviceID → socketID
// reverse lookup at flush time).
//
// Initial state is StateNormal — the IDENTIFY handler flips to
// StateSyncing synchronously immediately afterward if the seq
// comparison detects a sync requirement. Starting at Normal keeps
// pre-sync dispatches (rare; the substrate has barely-started
// serving this device) on the realtime path.
func (m *Manager) Initialize(deviceID, socketID string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.byDeviceID[deviceID] = &devicesync.RuntimeState{
		State:          devicesync.StateNormal,
		SocketID:       socketID,
		RealtimeBuffer: nil, // lazy-alloc on first AppendToBuffer
		LastSyncedSeq:  0,
	}
}

// Get returns a SHALLOW COPY of the runtime state for the device,
// or zero-value + false when none exists. Callers must NOT mutate
// the returned struct — go through SetState / AppendToBuffer /
// SetLastSyncedSeq / DrainBuffer for any modification.
//
// The shallow-copy semantic isolates callers from the underlying
// pointer; the dispatcher's read-only state check is the primary
// caller and doesn't need a deep copy of the buffer slice (it
// only inspects State).
func (m *Manager) Get(deviceID string) (devicesync.RuntimeState, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	s, ok := m.byDeviceID[deviceID]
	if !ok {
		return devicesync.RuntimeState{}, false
	}
	return *s, true
}

// SetState transitions a device's State. No-op if the device has
// no runtime state (race with disconnect — defensive log + drop).
func (m *Manager) SetState(deviceID string, state devicesync.DeviceConnectionState) {
	m.mu.Lock()
	defer m.mu.Unlock()
	s, ok := m.byDeviceID[deviceID]
	if !ok {
		logger.Warn("devicesyncsession: SetState on missing device; ignored",
			"category", "DEVICE_SYNC",
			"deviceId", deviceID,
			"state", string(state),
		)
		return
	}
	s.State = state
}

// SetLastSyncedSeq updates the replay-side cursor. Called by the
// DeviceSyncService after each DEVICE_EVENT_BATCH emit so the
// sync-complete buffer drain filter (strict greater-than) knows
// which events are already on the wire via replay.
func (m *Manager) SetLastSyncedSeq(deviceID string, seq int64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	s, ok := m.byDeviceID[deviceID]
	if !ok {
		return
	}
	s.LastSyncedSeq = seq
}

// AppendToBuffer adds one event to the device's realtime buffer.
// The dispatcher calls this when the device is in StateSyncing.
// No-op + warn-log if the device has no runtime state (dispatch
// arrived for a disconnected/never-identified device — drop).
//
// The event's WirePayload is the already-transformed wire shape;
// flush emits it verbatim with no transformer re-invocation.
func (m *Manager) AppendToBuffer(deviceID string, event devicesync.BufferedEvent) {
	m.mu.Lock()
	defer m.mu.Unlock()
	s, ok := m.byDeviceID[deviceID]
	if !ok {
		logger.Warn("devicesyncsession: AppendToBuffer on missing device; dropped",
			"category", "DEVICE_SYNC",
			"deviceId", deviceID,
			"deviceSeq", event.DeviceSeq,
			"wireEventName", event.WireEventName,
		)
		return
	}
	s.RealtimeBuffer = append(s.RealtimeBuffer, event)
}

// DrainBuffer returns the events with DeviceSeq strictly greater
// than afterSeq, sorted ASC, and CLEARS the buffer atomically.
//
// Strict greater-than is the duplicate-defense: replay's last
// batch ended at afterSeq (already on the wire); any buffered
// event at the SAME seq is filtered out. Events with seq >
// afterSeq are events that arrived during SYNCING but weren't in
// any replay batch — they're the only ones the flush must emit.
//
// The buffer is cleared regardless of filter result — even if the
// filter excludes everything, the buffer's old slice is released
// so the next sync window starts fresh.
//
// Returns nil + zero side-effects when the device has no runtime
// state (race with disconnect).
func (m *Manager) DrainBuffer(deviceID string, afterSeq int64) []devicesync.BufferedEvent {
	m.mu.Lock()
	defer m.mu.Unlock()
	s, ok := m.byDeviceID[deviceID]
	if !ok {
		return nil
	}

	// Filter — strict greater-than.
	filtered := make([]devicesync.BufferedEvent, 0, len(s.RealtimeBuffer))
	for _, e := range s.RealtimeBuffer {
		if e.DeviceSeq > afterSeq {
			filtered = append(filtered, e)
		}
	}

	// Sort ASC by DeviceSeq for deterministic flush order.
	// Cross-event-type dispatches can interleave in insertion
	// order; the seq ordering is the contract clients rely on.
	sort.Slice(filtered, func(i, j int) bool {
		return filtered[i].DeviceSeq < filtered[j].DeviceSeq
	})

	// Clear the buffer — releases the old underlying array for GC
	// and starts the next sync window from empty.
	s.RealtimeBuffer = nil

	return filtered
}

// Dispose removes the device's runtime record. Called by the
// disconnect handler before sessionStore.Delete. Idempotent — a
// double-dispose (rare; defensive against handler-chain
// reordering) is a no-op.
func (m *Manager) Dispose(deviceID string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.byDeviceID, deviceID)
}

