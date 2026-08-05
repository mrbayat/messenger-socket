// Package devicereplay loads pages of stored device events via the
// device-event-store gRPC service and projects them onto the realtime
// wire shape for Phase 3 sync replay.
//
// One method (LoadBatch); the heavy lifting is in the registry-
// driven payload deserialization + transformer invocation that
// makes a replayed event wire-indistinguishable from a realtime
// dispatch. Client UI code processes the same shape regardless of
// which path delivered the event.
//
// Per-row pipeline:
//
//  1. Look up the row's event_type in the wire-transformer
//     registry. Miss → fail-fast error (replay correctness
//     requires completeness; silent skip would create a gap the
//     client cannot reconcile).
//  2. Deserialize the BLOB payload via the registry's decoder into
//     the concrete internal payload struct (the SAME struct
//     realtime dispatch puts in the substrate envelope).
//  3. Reconstruct a deviceevent.DeviceEvent envelope from the row
//     fields + deserialized payload.
//  4. Invoke the registry's transformer (the SAME function
//     realtime uses) to produce the public wire payload.
//
// PAGINATION: clients drive pagination by sending DEVICE_SYNC_NEXT
// with their lastDeviceEventSeq. The server is stateless on
// cursor — no checkpoint table, no in-memory page index. Page size
// and HasMore are owned by the upstream DeviceEventStore LoadBatch
// RPC (limit+1 pagination on the store side).
package devicereplay

import (
	"context"
	"fmt"

	"socket-gateway-service/internal/application/port"
	"socket-gateway-service/internal/application/service/wiretransformerregistry"
	"socket-gateway-service/internal/domain/deviceevent"
	"socket-gateway-service/internal/domain/deviceeventstore"
)

// Batch is one page of replay events plus the client-facing
// pagination metadata.
type Batch struct {
	// Events are the wire-payload outputs of the per-event
	// transformer. Each element is the exact value the client
	// would have received in realtime (transformer-produced
	// {event, status, data} envelope, the project's wire
	// convention).
	Events []any

	// NextSeq is the highest device_seq in the batch — the client
	// sends this as `lastDeviceEventSeq` on the next
	// DEVICE_SYNC_NEXT request. When the batch is empty, NextSeq
	// echoes the caller's afterSeq (so the client's bookkeeping
	// stays sane on the empty-tail case) unless the upstream
	// store already returned a cursor.
	NextSeq int64

	// HasMore is true when more events exist beyond this batch
	// (reported by the upstream LoadBatch RPC). False signals
	// sync completion — the caller flushes the buffer and
	// transitions to NORMAL.
	HasMore bool
}

// Service loads + projects replay batches.
type Service struct {
	store    port.DeviceEventStoreClient
	registry *wiretransformerregistry.Registry
}

// NewService wires the replay service from the DeviceEventStore
// gRPC client and the wire-transformer registry.
func NewService(
	store port.DeviceEventStoreClient,
	registry *wiretransformerregistry.Registry,
) *Service {
	return &Service{store: store, registry: registry}
}

// LoadBatch fetches one page of events for the device via the
// DeviceEventStore gRPC LoadBatch RPC and returns the wire-shape
// projection.
//
// gRPC / transport error: surfaced as-is (caller — DeviceSyncService
// — translates to INTERNAL_SERVER_ERROR + keeps the device in
// SYNCING). Retry + circuit-breaker run on the connection
// interceptors installed by the gRPC manager.
//
// Registry miss for any row: surfaced as a fail-fast error. This
// is a programmer / deploy error (a code-vs-data mismatch where
// an event_type lives in storage without a matching wire
// transformer in the deployed binary). Replaying past such a row
// would silently drop a delivery; better to surface and let the
// operator triage.
func (s *Service) LoadBatch(ctx context.Context, deviceID string, afterSeq int64) (Batch, error) {
	result, err := s.store.LoadBatch(ctx, deviceID, afterSeq)
	if err != nil {
		return Batch{}, fmt.Errorf("devicereplay: load batch: %w", err)
	}

	events := make([]any, 0, len(result.Events))
	for _, row := range result.Events {
		wire, err := s.rowToWireEvent(row)
		if err != nil {
			// Wrap with deviceID + the offending row's seq for
			// triage; bubble up. The caller stays in SYNCING.
			return Batch{}, fmt.Errorf(
				"devicereplay: row %d for device %q: %w",
				row.DeviceSeq, deviceID, err,
			)
		}
		events = append(events, wire)
	}

	nextSeq := result.NextSeq
	if len(result.Events) == 0 && nextSeq == 0 {
		// Defensive: empty page with an unset upstream cursor
		// echoes the caller's afterSeq so client bookkeeping
		// stays sane (matches the previous durable-store path
		// empty-tail contract).
		nextSeq = afterSeq
	}

	return Batch{Events: events, NextSeq: nextSeq, HasMore: result.HasMore}, nil
}

// rowToWireEvent projects one stored row onto the realtime wire
// shape using the registry-bound decoder + transformer for the
// row's event_type.
//
// Returns an error on unknown event_type (programmer / deploy
// error — registry was not populated for this type at bootstrap)
// or on payload-deserialization failure (data corruption / format
// drift). Both bubble up as fail-fast — replay correctness
// requires completeness.
func (s *Service) rowToWireEvent(row deviceeventstore.Entity) (any, error) {
	mapping, ok := s.registry.Get(deviceevent.EventType(row.EventType))
	if !ok {
		return nil, fmt.Errorf("unknown event_type %q (registry miss; code-vs-data drift)", row.EventType)
	}

	payload, err := mapping.DecodePayload(row.Payload)
	if err != nil {
		return nil, fmt.Errorf("payload decode for event_type %q: %w", row.EventType, err)
	}

	// Reconstruct the substrate envelope from row fields + the
	// typed payload. The transformer reads envelope.DeviceSeq,
	// envelope.Payload (type-asserts to its concrete struct),
	// envelope.CreatedAt as in realtime — IDENTICAL inputs ⇒
	// IDENTICAL output.
	envelope := deviceevent.DeviceEvent{
		DeviceSeq: row.DeviceSeq,
		EventType: deviceevent.EventType(row.EventType),
		Payload:   payload,
		CreatedAt: row.CreatedAt.UnixMilli(),
		// Metadata: not persisted in device_events (Phase 2
		// schema omits it). Realtime dispatch sets it from
		// DispatchOptions.Metadata; replay reconstructs without
		// it — every consumer of the wire payload reads from
		// the transformer's output, which doesn't reference
		// envelope.Metadata for any current event type.
	}

	wire := mapping.Transformer(envelope)
	if wire == nil {
		// Transformer-returns-nil is the realtime "skip emit"
		// signal (defensive against type-assertion failures).
		// At replay time, returning nil is suspicious — we just
		// fed it a freshly-decoded typed payload of the SAME
		// shape realtime uses. Surface as an error so the
		// operator can see the regression.
		return nil, fmt.Errorf("transformer returned nil for event_type %q (type-assert mismatch?)", row.EventType)
	}
	return wire, nil
}
