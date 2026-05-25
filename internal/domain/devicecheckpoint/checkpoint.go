// Package devicecheckpoint is the domain layer for the
// device_seq_checkpoint table — a server-side record of the
// highest device_seq the substrate had allocated for each device
// at its most recent disconnect.
//
// One row per device (PRIMARY KEY device_id; upsert semantics on
// repeat disconnects). Distinct from device_events (the per-event
// row store): device_events is the append-only event log;
// device_seq_checkpoint is a single-row state snapshot per device.
//
// Pure Go — no infrastructure imports.
//
// CURRENT USE: written on every disconnect. The persisted record is
// available for operational visibility (how far has a disconnected
// device fallen behind?) and for future server-side recovery
// heuristics. Phase 3 sync is still client-driven (the client's
// lastDeviceEventSeq is the source of truth for replay); this
// checkpoint is the server-side counterpart that future phases can
// consult when the client has no record of its own.
package devicecheckpoint

import (
	"context"
	"time"
)

// Checkpoint is the single-row state snapshot per device.
//
// LastDeviceSeq is the highest sequence the substrate had allocated
// for this device via DeviceSequenceService (Redis INCR cursor) at
// the moment of upsert. It is the SERVER's view of the device's
// progress — the client may be behind this value (events allocated
// but not yet delivered to the client).
//
// CheckpointedAt is the server-side wall-clock time of the upsert.
// Useful for observability ("when did this device last
// disconnect?") and for future stale-checkpoint policies.
type Checkpoint struct {
	DeviceID        string
	LastDeviceSeq   int64
	CheckpointedAt  time.Time
}

// Repository is the application-side abstraction over the
// device_seq_checkpoint table. The Cassandra-backed implementation
// lives in internal/infrastructure/cassandra/devicecheckpoint.
//
// One method by design — write-only from the gateway's
// perspective. Read use cases (operational dashboards, future
// recovery heuristics) belong to other services and would extend
// this interface with their own methods then.
type Repository interface {
	// Upsert writes a checkpoint row. Cassandra INSERT is upsert
	// by default, so calling this repeatedly for the same deviceID
	// overwrites the prior row with the new (LastDeviceSeq,
	// CheckpointedAt) pair — exactly the semantic we want on
	// repeat disconnects.
	//
	// Returns a non-nil error on driver / transport failure. The
	// caller (disconnect handler) treats failures as best-effort
	// (log + continue) — losing a checkpoint write is recoverable
	// (the next disconnect re-writes; until then operational
	// visibility is stale).
	Upsert(ctx context.Context, cp Checkpoint) error
}
