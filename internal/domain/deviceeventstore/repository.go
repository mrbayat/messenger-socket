package deviceeventstore

import "context"

// Repository is the application-side abstraction over the
// device_events table. The Kafka consumer depends on this
// interface; the gocql-backed implementation lives in the
// infrastructure layer.
//
// Single method by design — Phase 2 only persists; reads (replay,
// dump-for-device, etc.) are Phase 3+. When read methods land, they
// extend this interface; the consumer's dependency stays
// write-only.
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
}
