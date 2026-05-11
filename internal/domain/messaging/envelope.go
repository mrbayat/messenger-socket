// Package messaging holds the wire-payload types and constants for
// inbound Kafka traffic — the gateway's "things consumed from the bus"
// domain.
//
// Layering: this package is pure Go; no infrastructure imports. The
// envelope type and the DecodeEnvelope helper are shared by every
// future consumer; per-topic payload structs live alongside the
// envelope in topic-named files (e.g., user_contacts.go) so a future
// presence consumer adds its file and nothing else.
package messaging

import (
	"encoding/json"
	"fmt"
	"time"
)

// KafkaEnvelope is the canonical shape of every message the gateway
// consumes from Kafka. It mirrors the cross-platform contract:
//
//	{
//	  "id": "...",
//	  "action": "...",
//	  "data": { ...event-specific... },
//	  "timestamp": "2024-01-01T00:00:00Z",
//	  "metadata": { "service": "...", "version": "..." }
//	}
//
// Use generics on T so each consumer parses the same envelope with a
// strongly-typed Data payload (no map[string]any in handlers). The
// type parameter resolves at compile time — no reflection, no boxing
// on the consume path.
type KafkaEnvelope[T any] struct {
	ID        string        `json:"id"`
	Action    string        `json:"action"`
	Data      T             `json:"data"`
	Timestamp time.Time     `json:"timestamp"`
	Metadata  KafkaMetadata `json:"metadata"`
}

// KafkaMetadata is the envelope's metadata block. Version is
// optional; producers may omit it.
type KafkaMetadata struct {
	Service string `json:"service"`
	Version string `json:"version,omitempty"`
}

// DecodeEnvelope unmarshals raw JSON bytes into the envelope shape
// parameterised by T. Reusable by every consumer — the only
// per-consumer code is the type parameter at the call site.
//
// stdlib encoding/json is used deliberately: the throughput target
// for this gateway is comfortably within stdlib's range, and pulling
// in a faster JSON library would buy a microsecond at the cost of a
// dependency the codebase doesn't otherwise need.
func DecodeEnvelope[T any](raw []byte) (KafkaEnvelope[T], error) {
	var env KafkaEnvelope[T]
	if err := json.Unmarshal(raw, &env); err != nil {
		return env, fmt.Errorf("messaging: decode envelope: %w", err)
	}
	return env, nil
}
