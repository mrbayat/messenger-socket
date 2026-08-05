package deviceeventstore

import "time"

// Entity is the stored-row shape for a persisted device event —
// returned by DeviceEventStore gRPC LoadBatch and projected onto
// the realtime wire by Phase 3 replay (devicereplay).
//
// Field roles:
//
//   - DeviceID / UserID — routing identity
//   - DeviceSeq         — per-device monotonic cursor
//   - EventType         — registry key for decode + transform
//   - Payload           — raw internal substrate JSON bytes
//   - CreatedAt         — event timestamp
type Entity struct {
	DeviceID  string
	UserID    string
	DeviceSeq int64
	EventType string
	Payload   []byte
	CreatedAt time.Time
}
