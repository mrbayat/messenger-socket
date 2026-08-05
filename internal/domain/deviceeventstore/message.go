// Package deviceeventstore is the domain layer for the device-event
// substrate persistence pipeline — Kafka publish of every dispatched
// event, and the stored-row shape returned by DeviceEventStore gRPC
// LoadBatch for offline replay.
//
// This package defines two small contracts:
//
//   - Message: the Kafka payload shape on topic device-event-store.
//     The gateway publisher writes it (key = deviceId).
//   - Entity: the stored-row shape returned by the external
//     device-event-store service (gRPC LoadBatch) and projected
//     onto the realtime wire by Phase 3 replay.
//
// Pure Go — no infrastructure imports.
//
// Why a separate package: persistence has its own concerns (schema,
// serialization, retention) distinct from the substrate envelope.
// The substrate's deviceevent.DeviceEvent is the on-the-wire-to-the-
// client transport shape; this package's Message/Entity are the
// storage / cross-service shapes. Keeping them separate means the
// wire contract can evolve without touching persistence and vice
// versa.
package deviceeventstore

// Message is the Kafka payload shape on the device-event-store
// topic. The publisher (in internal/application/service/
// deviceeventstorepublisher) writes one of these per device per
// dispatched event. Persistence is owned by the external
// device-event-store service.
//
// JSON tags use camelCase to match the project's existing Kafka
// envelope conventions.
//
// Payload field carries the JSON-serialized INTERNAL substrate
// payload (the PayloadBuilder's output) — NOT the public wire
// envelope. Persistence is the source of truth for offline replay;
// the wire shape is transport that can evolve independently.
//
// CreatedAt is ISO 8601 (RFC 3339) for portability across
// languages/services that may consume this topic.
type Message struct {
	DeviceID  string `json:"deviceId"`
	UserID    string `json:"userId"`
	DeviceSeq int64  `json:"deviceSeq"`
	EventType string `json:"eventType"`
	Payload   string `json:"payload"`
	CreatedAt string `json:"createdAt"`
}
