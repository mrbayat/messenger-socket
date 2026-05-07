package port

// Envelope is the wire-format the gateway uses for client traffic. It is
// intentionally tiny: an event name and an opaque payload. The codec
// translates between Envelope and raw frame bytes.
type Envelope struct {
	Event   string `json:"event"`
	Payload []byte `json:"payload,omitempty"`
}

// Codec encodes outbound envelopes and decodes inbound frames. JSON is
// the Phase 2 default but the indirection lets us drop in MessagePack or
// protobuf later without touching transport or registry code.
type Codec interface {
	Encode(env Envelope) ([]byte, error)
	Decode(frame []byte) (Envelope, error)
}
