// Package codec contains the wire-format implementations the gateway uses
// for client traffic. JSON is the Phase 2 default; the indirection lets
// us drop in MessagePack or protobuf later without touching transport or
// registry code.
package codec

import (
	"encoding/json"
	"fmt"

	"github.com/matfa/api-gateway-websocket/internal/application/port"
)

// JSONCodec is the default port.Codec implementation.
type JSONCodec struct{}

// NewJSONCodec returns a ready-to-use JSON codec.
func NewJSONCodec() *JSONCodec { return &JSONCodec{} }

// Encode renders env to bytes.
func (JSONCodec) Encode(env port.Envelope) ([]byte, error) {
	b, err := json.Marshal(env)
	if err != nil {
		return nil, fmt.Errorf("codec encode: %w", err)
	}
	return b, nil
}

// Decode parses frame into an Envelope.
func (JSONCodec) Decode(frame []byte) (port.Envelope, error) {
	var env port.Envelope
	if err := json.Unmarshal(frame, &env); err != nil {
		return port.Envelope{}, fmt.Errorf("codec decode: %w", err)
	}
	if env.Event == "" {
		return port.Envelope{}, fmt.Errorf("codec decode: missing event")
	}
	return env, nil
}
