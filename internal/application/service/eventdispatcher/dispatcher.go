// Package eventdispatcher is the SOLE entry point for emitting
// device events on the substrate. Business services MUST call the
// dispatcher — never reach for the routing Dispatcher or the
// Socket.IO server directly.
//
// SOLE EMIT PATH: EmitAssigned. Every substrate event is first
// persisted by its caller through DeviceEventStore AppendBatch
// (DIRECT_MESSAGE_SEND, EDIT_DIRECT_MESSAGE,
// DIRECT_MESSAGE_DELETE_FOR_EVERYONE_SYNC,
// DIRECT_MESSAGE_DELETE_FOR_ME_SYNC, DIRECT_MESSAGE_DELETE_CHAT_SYNC,
// DIRECT_MESSAGE_CLEAR_SYNC, user:sync:contacts, SESSION_LOGOUT;
// live PIN_CHAT_SYNC / ARCHIVE_CHAT_SYNC no longer use this path);
// the caller then hands the
// store-assigned device_seq of each device to EmitAssigned, which
// builds the envelope, applies the wire transformer, and routes it.
// The dispatcher therefore neither allocates seqs nor persists, and
// depends only on the routing Dispatcher. Offline recovery is
// DeviceEventStore-backed replay (gRPC LoadBatch on reconnect).
//
// HISTORY (removed): the Phase 1/2 DispatchToDevices path allocated
// device_seq with a Redis INCR (device_seq:{deviceId}) and published
// every event to the Kafka device-event-store topic. Both are gone;
// the store no longer consumed that topic.
//
// SEMANTICS:
//
//   - Fire-and-forget at the API level: emit failures are logged,
//     never returned; the events are already durable, so a missed
//     emit is recovered by replay.
//
//   - Per-device payloads. Same logical event, possibly DIFFERENT
//     ciphertext per device (E2EE).
//
//   - Cross-device parallelism: each device's emit runs in its own
//     goroutine.
package eventdispatcher

import (
	"context"
	"fmt"
	"log/slog"
	stdsync "sync"
	"time"

	"socket-gateway-service/internal/application/response"
	"socket-gateway-service/internal/application/routing/dispatcher"
	"socket-gateway-service/internal/domain/deviceevent"
)

// PayloadBuilder defers payload construction until dispatch time.
type PayloadBuilder = func() any

// WireTransformer maps the substrate's INTERNAL envelope into the
// PUBLIC wire payload a client actually receives.
type WireTransformer func(envelope deviceevent.DeviceEvent) any

// DispatchOptions tunes a single EmitAssigned call. Pass nil for the
// substrate-default behavior (no transformer, no metadata) — but
// without DeviceUserIDs no device can be routed (see DeviceUserIDs).
type DispatchOptions struct {
	// Transformer rewrites the wire payload. When nil, the substrate
	// emits the default wrapping (response.Success(eventType, envelope)).
	Transformer WireTransformer

	// Metadata is forwarded into the substrate envelope's Metadata
	// field.
	Metadata map[string]any

	// DeviceUserIDs maps target deviceID → owning userID. Routing
	// (RouteToDevice) needs the userID. Same key set as the
	// payloadBuilders map (one userID per target device).
	//
	// For the common case where every device in a call belongs to
	// the same user, use the UniformDeviceUserIDs helper to build the
	// map in one line. Dual-user callers (e.g. delete-for-everyone,
	// which reaches receiver devices AND sender-companion devices)
	// build the map per-device.
	//
	// A missing entry for a target deviceID is non-fatal: the
	// dispatcher logs a warning and skips routing for that device.
	DeviceUserIDs map[string]string
}

// UniformDeviceUserIDs builds a per-device userID map for the
// common case where every target device belongs to the same user.
// Use at call sites where the emit is single-user (most of them):
//
//	options := &eventdispatcher.DispatchOptions{
//	    Transformer:   myTransformer,
//	    DeviceUserIDs: eventdispatcher.UniformDeviceUserIDs(deviceIDs, userID),
//	}
//
// Dual-user callers build the map per-device in their own loop;
// don't use this helper there.
func UniformDeviceUserIDs(deviceIDs []string, userID string) map[string]string {
	m := make(map[string]string, len(deviceIDs))
	for _, d := range deviceIDs {
		m[d] = userID
	}
	return m
}

// Service is the canonical EventDispatcher implementation. Its only
// dependency is the routing Dispatcher used for delivery.
//
// Realtime emits are ALWAYS delivered straight to the device. (The
// former Phase-3 emit-vs-buffer path — hold events while a device
// was replaying, flush at sync-complete — has been removed; offline
// recovery is handled entirely by DeviceEventStore-backed replay,
// which re-reads persisted events on reconnect via gRPC LoadBatch.)
type Service struct {
	dispatch dispatcher.Dispatcher
}

// NewService constructs the dispatcher. Delivery uses directed-routing
// Dispatcher.RouteToDevice.
func NewService(dispatch dispatcher.Dispatcher) *Service {
	return &Service{dispatch: dispatch}
}

// AssignedTarget is one device of a single-user emit with its
// store-assigned seq and internal payload.
type AssignedTarget struct {
	DeviceID string
	Seq      int64
	Payload  any
}

// EmitAssignedTargets is EmitAssigned for the single-user case: every
// target device belongs to userID. It builds the device list, seq map,
// and payload builders from targets and routes with
// UniformDeviceUserIDs. Empty targets is a no-op. Dual-user callers
// (delete-for-everyone) build their own maps and call EmitAssigned.
func (s *Service) EmitAssignedTargets(
	ctx context.Context,
	userID string,
	eventType deviceevent.EventType,
	targets []AssignedTarget,
	transformer WireTransformer,
) {
	if len(targets) == 0 {
		return
	}

	deviceIDs := make([]string, 0, len(targets))
	seqs := make(map[string]int64, len(targets))
	builders := make(map[string]PayloadBuilder, len(targets))
	for _, t := range targets {
		payload := t.Payload
		deviceIDs = append(deviceIDs, t.DeviceID)
		seqs[t.DeviceID] = t.Seq
		builders[t.DeviceID] = func() any { return payload }
	}

	s.EmitAssigned(ctx, deviceIDs, eventType, seqs, builders, &DispatchOptions{
		Transformer:   transformer,
		DeviceUserIDs: UniformDeviceUserIDs(deviceIDs, userID),
	})
}

// EmitAssigned emits ONE logical event to MANY devices whose
// device_seq was already assigned (and the event already persisted)
// by the caller through DeviceEventStore AppendBatch.
//
// Per device: build the envelope with seqByDevice[deviceID], apply
// the transformer (or default wrap), and RouteToDevice. A device
// without a seq or builder is skipped; an empty userID in
// DeviceUserIDs skips routing.
//
// SINGLE COUNTER: every event takes its device_seq from the store's
// counter, and IDENTIFY's replay decision reads the same store
// (LoadBatch after lastDeviceEventSeq). The legacy Redis
// device_seq:{id} counter is neither written nor read. Seqs issued
// by it before the cutover are not reconciled with store seqs.
//
// Best-effort: emits run in parallel per device and failures are
// logged; returns once every emit attempt has finished.
func (s *Service) EmitAssigned(
	ctx context.Context,
	deviceIDs []string,
	eventType deviceevent.EventType,
	seqByDevice map[string]int64,
	payloadBuilders map[string]PayloadBuilder,
	options *DispatchOptions,
) {
	if len(deviceIDs) == 0 {
		return
	}

	createdAtMs := time.Now().UnixMilli()
	metadata := metadataOf(options)

	var wg stdsync.WaitGroup
	for _, deviceID := range deviceIDs {
		seq, ok := seqByDevice[deviceID]
		if !ok {
			slog.Warn("event-dispatcher: missing assigned seq for device",
				"category", "DISPATCH",
				"deviceId", deviceID,
				"eventType", string(eventType),
			)
			continue
		}
		builder, ok := payloadBuilders[deviceID]
		if !ok {
			slog.Warn("event-dispatcher: missing payload builder for device",
				"category", "DISPATCH",
				"deviceId", deviceID,
				"eventType", string(eventType),
			)
			continue
		}

		userID := userIDFor(options, deviceID)

		wg.Add(1)
		go func(deviceID, userID string, seq int64, builder PayloadBuilder) {
			defer wg.Done()
			defer func() {
				if r := recover(); r != nil {
					slog.Error("event-dispatcher: per-device panic recovered",
						"category", "DISPATCH",
						"deviceId", deviceID,
						"eventType", string(eventType),
						"panic", fmt.Sprintf("%v", r),
					)
				}
			}()

			envelope := deviceevent.DeviceEvent{
				DeviceSeq: seq,
				EventType: eventType,
				Payload:   builder(),
				Metadata:  metadata,
				CreatedAt: createdAtMs,
			}

			wire, ok := buildWirePayload(envelope, options)
			if !ok {
				slog.Warn("event-dispatcher: transformer returned nil; skipping per-device emit",
					"category", "DISPATCH",
					"deviceId", deviceID,
					"eventType", string(eventType),
				)
				return
			}

			s.deliver(ctx, userID, deviceID, envelope, wire)
		}(deviceID, userID, seq, builder)
	}
	wg.Wait()
}

// deliver routes the wire payload to the device's live sessions via
// directed routing (RouteToDevice). The event is already persisted
// by the caller, so route failure is best-effort: the next
// reconnect's replay fills any gap.
//
// Realtime events are ALWAYS delivered immediately — there is no
// emit-vs-buffer decision anymore. A device that is mid-replay receives
// realtime events directly (interleaved with its replay batches); the
// client de-dupes/orders by the per-event deviceSeq.
//
// MULTI-NODE NOTE: RouteToDevice resolves (user,device) via the
// Connection Registry and publishes to the owning node's inbox —
// no Socket.IO room / Redis adapter.
func (s *Service) deliver(
	ctx context.Context,
	userID string,
	deviceID string,
	envelope deviceevent.DeviceEvent,
	wire any,
) {
	if userID == "" {
		slog.Warn("event-dispatcher: skip route; empty userID",
			"category", "DISPATCH",
			"deviceId", deviceID,
			"eventType", string(envelope.EventType),
		)
		return
	}
	if err := s.dispatch.RouteToDevice(ctx, userID, deviceID, wire); err != nil {
		// Already persisted; route failure is best-effort (replay on
		// next client connect will pick up the gap).
		slog.Error("event-dispatcher: route failed (event persisted; replay recovers)",
			"category", "DISPATCH",
			"userId", userID,
			"deviceId", deviceID,
			"eventType", string(envelope.EventType),
			"deviceSeq", envelope.DeviceSeq,
			"error", err.Error(),
		)
	}
}

// userIDFor returns the userID for a device from options, or "" if
// options or the map is nil. The empty-string case is handled by
// deliver (log + skip routing).
func userIDFor(options *DispatchOptions, deviceID string) string {
	if options == nil || options.DeviceUserIDs == nil {
		return ""
	}
	return options.DeviceUserIDs[deviceID]
}

// metadataOf returns the Metadata from options, or nil if options is
// nil. Trivial helper that makes the dispatch methods read cleanly.
func metadataOf(options *DispatchOptions) map[string]any {
	if options == nil {
		return nil
	}
	return options.Metadata
}

// buildWirePayload converts the substrate's internal envelope to the
// public wire payload, applying the transformer if one is supplied.
//
// Returns (payload, true) on success. Returns (nil, false) when the
// transformer is supplied but returns nil — caller should log + skip
// emit (a nil transformer return means "this device's payload could
// not be built; do not emit garbage").
//
// Default (no transformer): wraps in the project-standard
// response.Success(eventType, envelope) — produces the
// {event, status, data} outer with the full substrate envelope
// inside `data`. Substrate-native shape; suitable for events whose
// wire contract IS the substrate envelope.
//
// With transformer: returns the transformer's output verbatim. The
// transformer is fully responsible for the wire shape (including
// any response.Success wrapping); the substrate adds nothing on
// top.
func buildWirePayload(envelope deviceevent.DeviceEvent, options *DispatchOptions) (any, bool) {
	if options != nil && options.Transformer != nil {
		wire := options.Transformer(envelope)
		if wire == nil {
			return nil, false
		}
		return wire, true
	}
	return response.Success(string(envelope.EventType), envelope), true
}
