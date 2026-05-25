package deviceeventstore

import "context"

// Repository is the application-side abstraction over the
// device_events table. The Kafka consumer + the Phase 3 replay
// service depend on this interface; the gocql-backed
// implementation lives in the infrastructure layer.
//
// Two methods today:
//
//   - SaveDeviceEvent (Phase 2): consumer-side INSERT.
//   - GetEventsAfterSeq (Phase 3): replay-side range scan.
type Repository interface {
	// SaveDeviceEvent inserts one row into device_events. The
	// (device_id, device_seq) primary key means a duplicate is an
	// upsert (Cassandra INSERT is upsert by default) — Kafka
	// redelivery on transient consumer failure cannot corrupt the
	// row, only re-write the same data.
	//
	// Returns a non-nil error on failure; the consumer then RETURNS
	// the error to its Kafka driver, which (per the project's
	// auto-commit-on-handled convention) effectively retries the
	// message via Kafka redelivery. A future phase adds a DLQ for
	// chronic failures.
	SaveDeviceEvent(ctx context.Context, entity Entity) error

	// GetEventsAfterSeq loads up to `limit` events for one device
	// with device_seq strictly greater than `afterSeq`, ordered ASC.
	// Powers the Phase 3 replay batch path — every call is a clean
	// clustering-key range scan within a single partition (the
	// schema's PK is (device_id, device_seq) ASC).
	//
	// Returns an empty slice (not nil) when no events match — the
	// caller uses `len(events) == 0` (or the replay's hasMore flag
	// derivation) to detect the end of replay.
	//
	// A non-nil error indicates a driver-level failure. The replay
	// service keeps the device in SYNCING state on error so the
	// client can retry via reconnect; do NOT silently return empty.
	GetEventsAfterSeq(ctx context.Context, deviceID string, afterSeq int64, limit int) ([]Entity, error)
}
