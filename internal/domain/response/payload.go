package response

// ResponsePayload is the standard server-to-client envelope. Every event
// the gateway emits — now and in the future — uses this exact shape.
//
// The type parameter T determines the data field's JSON shape: pass
// struct{} for events with no body (HEARTBEAT_ACK), a typed struct for
// rich payloads, or *T for genuinely optional data (omitempty kicks in
// on a nil pointer).
type ResponsePayload[T any] struct {
	Event  string     `json:"event"`
	Status StatusType `json:"status"`
	Data   T          `json:"data,omitempty"`
}

// EventName returns the logical event name carried in the envelope, so
// delivery code can label telemetry without re-parsing the encoded frame.
func (p ResponsePayload[T]) EventName() string { return p.Event }
