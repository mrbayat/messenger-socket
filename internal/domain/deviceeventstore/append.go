package deviceeventstore

// AppendEntry is one device event to persist via the DeviceEventStore
// AppendBatch RPC. The store allocates its device_seq.
//
// Field roles:
//
//   - DeviceID / UserID — routing identity of the target device
//   - EventType         — registry key replay uses to decode + transform
//   - Payload           — JSON of the INTERNAL substrate payload struct
//     (never the {event,status,data} wire envelope)
//   - IdempotencyKey    — optional; when set, the store does not append
//     a duplicate row for a repeated key
type AppendEntry struct {
	DeviceID       string
	UserID         string
	EventType      string
	Payload        []byte
	IdempotencyKey string
}

// AppendedEvent is the store-assigned device_seq for one AppendEntry.
// AppendBatch returns them in request order.
type AppendedEvent struct {
	DeviceID  string
	DeviceSeq int64
}
