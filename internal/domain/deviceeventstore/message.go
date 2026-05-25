// Package deviceeventstore is the domain layer for Phase 2 of the
// device-event substrate — asynchronous persistence of every
// dispatched event through Kafka into a Cassandra device_events
// table for offline replay (Phase 3+).
//
// This package defines three small contracts:
//
//   - Message: the Kafka payload shape. Producer writes it,
//     consumer reads it. JSON on the wire.
//   - Entity: the Cassandra row shape. Repository accepts it,
//     INSERTs it.
//   - Repository: the interface the consumer depends on — the
//     gocql-backed implementation lives in
//     internal/infrastructure/cassandra/deviceevents.
//
// Pure Go — no infrastructure imports.
//
// Why a separate package: persistence has its own concerns (schema,
// serialization, retention) distinct from the substrate envelope.
// The substrate's deviceevent.DeviceEvent is the on-the-wire-to-the-
// client transport shape; this package's Message/Entity are the
// on-the-wire-to-Cassandra storage shape. Keeping them separate
// means the wire contract can evolve without touching persistence
// and vice versa.
package deviceeventstore

// Message is the Kafka payload shape on the device-event-store
// topic. The publisher (in internal/application/service/
// deviceeventstorepublisher) writes one of these per device per
// dispatched event; the consumer reads and converts to Entity for
// persistence.
//
// JSON tags use camelCase to match the project's existing Kafka
// envelope conventions; the Cassandra column names are snake_case
// (set at the schema level), and the repository handles the
// mapping.
//
// Payload field carries the JSON-serialized INTERNAL substrate
// payload (the PayloadBuilder's output) — NOT the public wire
// envelope. Persistence is the source of truth for offline replay;
// the wire shape is transport that can evolve independently.
//
// CreatedAt is ISO 8601 (RFC 3339) for portability across
// languages/services that may consume this topic; the consumer
// parses to time.Time before writing the Cassandra TIMESTAMP.
type Message struct {
	DeviceID  string `json:"deviceId"`
	UserID    string `json:"userId"`
	DeviceSeq int64  `json:"deviceSeq"`
	EventType string `json:"eventType"`
	Payload   string `json:"payload"`
	CreatedAt string `json:"createdAt"`
}
