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
//     registry.
//  2. Deserialize the BLOB payload via the registry's decoder into
//     the concrete internal payload struct (the SAME struct
//     realtime dispatch puts in the substrate envelope).
//  3. Reconstruct a deviceevent.DeviceEvent envelope from the row
//     fields + deserialized payload.
//  4. Invoke the registry's transformer (the SAME function
//     realtime uses) to produce the public wire payload.
//
// ERRORS: a row that fails steps 1, 2 or 4 (registry miss, decode
// error, nil transformer output) is logged and skipped; the cursor
// still advances past it. Such a row fails identically on every
// retry, so failing the page would pin the device on it forever and
// withhold every later event. A store / transport error fails the
// whole batch, since it may be transient.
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
	"log/slog"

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

	// Skipped counts rows of this page dropped by a row-level
	// conversion error. Internal only — never sent to the client.
	// Events empty with Skipped > 0 means the page was not empty.
	Skipped int
}

// Skip reasons logged for rows dropped from a replay page.
const (
	reasonRegistryMiss         = "registry_miss"
	reasonDecodeError          = "decode_error"
	reasonNilTransformerOutput = "nil_transformer_output"
)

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
// Row-level conversion error (registry miss, decode error, nil
// transformer output): the row is logged with its reason and
// counted in Batch.Skipped; the rest of the page is still returned
// and NextSeq still covers the skipped row.
func (s *Service) LoadBatch(ctx context.Context, deviceID string, afterSeq int64) (Batch, error) {
	result, err := s.store.LoadBatch(ctx, deviceID, afterSeq)
	if err != nil {
		return Batch{}, fmt.Errorf("devicereplay: load batch: %w", err)
	}

	events := make([]any, 0, len(result.Events))
	skipped := 0
	var maxRowSeq int64
	for _, row := range result.Events {
		maxRowSeq = max(maxRowSeq, row.DeviceSeq)
		wire, reason, err := s.rowToWireEvent(row)
		if err != nil {
			// Never log row.Payload: it carries message content.
			slog.Error("devicereplay: skipping unreplayable row",
				"category", "DEVICE_SYNC",
				"deviceId", deviceID,
				"deviceSeq", row.DeviceSeq,
				"eventType", row.EventType,
				"reason", reason,
				"error", err.Error(),
			)
			skipped++
			continue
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
	if nextSeq < maxRowSeq {
		// Upstream contract: NextSeq is the page's highest
		// device_seq. A lower value would hand the client a cursor
		// that re-reads rows already served (or skipped) here.
		nextSeq = maxRowSeq
	}

	return Batch{Events: events, NextSeq: nextSeq, HasMore: result.HasMore, Skipped: skipped}, nil
}

// rowToWireEvent projects one stored row onto the realtime wire
// shape using the registry-bound decoder + transformer for the
// row's event_type.
//
// On failure it also returns the skip reason: registry miss
// (code-vs-data drift — the deployed binary has no transformer for
// this event_type), decode error (data corruption / format drift),
// or nil transformer output.
func (s *Service) rowToWireEvent(row deviceeventstore.Entity) (any, string, error) {
	mapping, ok := s.registry.Get(deviceevent.EventType(row.EventType))
	if !ok {
		return nil, reasonRegistryMiss, fmt.Errorf("unknown event_type %q (registry miss; code-vs-data drift)", row.EventType)
	}

	payload, err := mapping.DecodePayload(row.Payload)
	if err != nil {
		return nil, reasonDecodeError, fmt.Errorf("payload decode for event_type %q: %w", row.EventType, err)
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
		return nil, reasonNilTransformerOutput, fmt.Errorf("transformer returned nil for event_type %q (type-assert mismatch?)", row.EventType)
	}
	return wire, "", nil
}
