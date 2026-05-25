package deviceeventstore

import "time"

// Entity is the Cassandra row shape for the device_events table.
// Field types match the column types:
//
//   - DeviceID  → TEXT
//   - UserID    → TEXT
//   - DeviceSeq → BIGINT
//   - EventType → TEXT
//   - Payload   → BLOB (raw bytes; the consumer passes through the
//     JSON-serialized internal payload it received from Kafka)
//   - CreatedAt → TIMESTAMP
//
// The consumer constructs Entity from Message before calling
// Repository.SaveDeviceEvent. The Payload []byte is the
// UTF-8-encoded JSON string from the Message.Payload (no second
// serialization round — the consumer just converts the string to
// bytes).
type Entity struct {
	DeviceID  string
	UserID    string
	DeviceSeq int64
	EventType string
	Payload   []byte
	CreatedAt time.Time
}
