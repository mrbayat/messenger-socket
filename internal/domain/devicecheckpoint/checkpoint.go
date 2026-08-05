// Package devicecheckpoint is the domain layer for the per-device
// sequence checkpoint — a server-side record of the highest
// device_seq the substrate had allocated for each device at its
// most recent disconnect.
//
// Distinct from device-event-store (the per-event append-only
// log): this is a single-row state snapshot per device, published
// to Kafka topic device-check-point (key = deviceId).
//
// Pure Go — no infrastructure imports.
//
// CURRENT USE: published on every disconnect. The record is
// available for operational visibility (how far has a disconnected
// device fallen behind?) and for future server-side recovery
// heuristics. Phase 3 sync is still client-driven (the client's
// lastDeviceEventSeq is the source of truth for replay); this
// checkpoint is the server-side counterpart that future phases can
// consult when the client has no record of its own.
package devicecheckpoint

// Message is the Kafka payload shape on the device-check-point
// topic. The publisher writes one of these per disconnect.
//
// JSON tags use camelCase to match the project's Kafka conventions.
// CheckpointedAt is ISO 8601 (RFC 3339 Nano) for portability across
// languages/services that may consume this topic.
//
// LastDeviceSeq is the highest sequence the substrate had allocated
// for this device via DeviceSequenceService (Redis INCR cursor) at
// the moment of publish. It is the SERVER's view of the device's
// progress — the client may be behind this value (events allocated
// but not yet delivered to the client).
type Message struct {
	DeviceID       string `json:"deviceId"`
	LastDeviceSeq  int64  `json:"lastDeviceSeq"`
	CheckpointedAt string `json:"checkpointedAt"`
}
