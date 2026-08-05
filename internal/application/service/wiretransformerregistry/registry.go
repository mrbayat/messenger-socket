// Package wiretransformerregistry is the per-event-type lookup
// table the Phase 3 replay path uses to reconstruct realtime wire
// payloads from persisted internal payloads (DeviceEventStore
// LoadBatch rows).
//
// At realtime dispatch time, the dispatcher has the typed internal
// payload in hand (e.g., a DirectMessageDeliveredPayload struct)
// and calls the per-event transformer directly. At replay time,
// the dispatcher only has the stored JSON bytes from persistence +
// the event_type discriminator; it needs to:
//
//  1. Type-erased deserialize the bytes back into the right
//     concrete struct.
//  2. Re-run the SAME transformer realtime used, producing the
//     IDENTICAL wire shape the client would have received in
//     realtime.
//
// This package's Registry is the lookup that ties (1) and (2) to
// the event_type. Each per-event wire.go contributes its mappings
// via an exported WireMappings() function; the gateway's DI
// composition root aggregates them at startup into one populated
// Registry.
//
// CONTRACT INVARIANTS:
//
//   - One Mapping per EventType. Duplicate registrations are a
//     programmer error and fail-fast at bootstrap.
//   - Every event_type that the dispatcher could persist MUST be
//     registered. Replay throws on lookup miss (correctness >
//     silent skip — a missed event would create a gap the client
//     can never reconcile).
//   - The Transformer MUST be the SAME function realtime uses
//     (identity, not equivalent). This is how replay events look
//     indistinguishable from realtime to client code.
package wiretransformerregistry

import (
	"fmt"

	"socket-gateway-service/internal/application/service/eventdispatcher"
	"socket-gateway-service/internal/domain/deviceevent"
)

// PayloadDecoder maps stored JSON bytes (from DeviceEventStore
// LoadBatch payload) to the concrete internal payload
// struct realtime dispatch uses (e.g.,
// deviceevent.DirectMessageDeliveredPayload). Returns the typed
// value as `any` so the dispatcher's existing WireTransformer
// signature can type-assert to its event-specific struct
// unchanged.
//
// Per-event wire.go modules implement this with a one-liner:
//
//	func(b []byte) (any, error) {
//	    var p deviceevent.DirectMessageDeliveredPayload
//	    if err := json.Unmarshal(b, &p); err != nil { return nil, err }
//	    return p, nil
//	}
type PayloadDecoder func([]byte) (any, error)

// Mapping is the registry's per-event-type entry. Combines the
// payload decoder (replay-side typed deserialization) with the
// transformer (shared with realtime).
type Mapping struct {
	// EventType is the substrate-internal discriminator that keys
	// the registry. Distinct per fanout direction for events with
	// dual fanout (e.g., the SEND/EDIT receiver vs sender-companion
	// fanouts each have their own EventType so the registry remains
	// one-to-one).
	EventType deviceevent.EventType

	// DecodePayload deserializes the stored JSON BLOB into the
	// concrete internal payload struct.
	DecodePayload PayloadDecoder

	// Transformer is the SAME function realtime uses. Passing the
	// wrong function (or a "replay-only" variant) would diverge
	// replay events from realtime events on the wire — silently
	// breaking client code that expects one wire shape per
	// EventType.
	Transformer eventdispatcher.WireTransformer
}

// Registry is the populated lookup table. Built once at gateway
// startup by aggregating each per-event wire.go's WireMappings()
// output. Safe for concurrent reads after construction; the
// Register method is NOT thread-safe (bootstrap-only — guard with
// composition-time ordering, not locks).
type Registry struct {
	byEventType map[deviceevent.EventType]Mapping
}

// New builds an empty Registry. Combine with Register to populate.
func New() *Registry {
	return &Registry{byEventType: make(map[deviceevent.EventType]Mapping)}
}

// Register inserts one Mapping. Returns an error on duplicate
// EventType — fail-fast at bootstrap so a programmer-error double-
// registration surfaces immediately, not as a confusing
// "transformer X ran when I expected Y" debugging session later.
//
// Not safe for concurrent calls; assume composition-root-only.
func (r *Registry) Register(m Mapping) error {
	if m.EventType == "" {
		return fmt.Errorf("wire-transformer-registry: empty EventType")
	}
	if m.DecodePayload == nil {
		return fmt.Errorf("wire-transformer-registry: nil DecodePayload for %q", m.EventType)
	}
	if m.Transformer == nil {
		return fmt.Errorf("wire-transformer-registry: nil Transformer for %q", m.EventType)
	}
	if _, exists := r.byEventType[m.EventType]; exists {
		return fmt.Errorf("wire-transformer-registry: duplicate EventType %q", m.EventType)
	}
	r.byEventType[m.EventType] = m
	return nil
}

// Get returns the Mapping for an EventType. ok=false when the
// event_type is unknown to the registry — callers (replay)
// translate this to a fail-fast error to preserve replay
// correctness (silent skip would create a gap the client can't
// reconcile).
func (r *Registry) Get(eventType deviceevent.EventType) (Mapping, bool) {
	m, ok := r.byEventType[eventType]
	return m, ok
}

// RegisterAll is a small ergonomic helper for the bootstrap
// provider — registers a slice of mappings in one call, returning
// on the first failure. Aggregates the per-package WireMappings()
// outputs.
func (r *Registry) RegisterAll(mappings []Mapping) error {
	for _, m := range mappings {
		if err := r.Register(m); err != nil {
			return err
		}
	}
	return nil
}
