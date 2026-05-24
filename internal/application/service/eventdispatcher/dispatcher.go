// Package eventdispatcher is the SOLE entry point for sending
// device events on the Phase 1 substrate. Business services
// (MessageService, ChatService, etc.) MUST call the dispatcher —
// never reach for port.Cache (Redis INCR), port.DeviceEventEmitter
// (Socket.IO emit), or the Socket.IO server directly.
//
// CENTRALIZATION is the whole point: future phases will add
// persistence, ACK tracking, replay, offline-buffer fallback, etc.
// Those concerns land HERE — inside the dispatcher — without
// touching business code. The Phase 1 dispatcher is intentionally
// minimal so the future-phase additions have a clear home.
//
// PHASE 1 SEMANTICS:
//
//   - Fire-and-forget. Dispatch errors are logged, NEVER thrown to
//     the caller. The business flow that called Dispatch* never
//     crashes because delivery failed.
//
//   - Offline devices are intentionally dropped. An emit to an
//     empty Socket.IO room is a silent no-op at the adapter level.
//     No persistence, no queue, no replay. Phase 2 adds offline
//     handling.
//
//   - Per-device payloads. Same logical event, DIFFERENT ciphertext
//     per device (E2EE). DispatchToDevices takes a per-device
//     payload-builder map so the caller composes one payload per
//     recipient device — there is no "broadcast same payload to N
//     rooms" shortcut. That would silently break E2EE.
//
//   - Sequence allocation is batched. DispatchToDevices uses the
//     DeviceSequenceService's pipeline path to allocate all sequence
//     numbers in ONE Redis round-trip.
package eventdispatcher

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"socket-gateway-service/internal/application/port"
	"socket-gateway-service/internal/application/response"
	"socket-gateway-service/internal/application/service/devicesequence"
	"socket-gateway-service/internal/domain/deviceevent"
	"socket-gateway-service/pkg/logger"
)

// PayloadBuilder defers payload construction until dispatch time.
// Phase 1 invokes the builder for every device in DispatchToDevices.
// Phase 2+ may skip builders for devices known to be offline /
// outside the active fanout window — keeping the builder lazy keeps
// that door open.
type PayloadBuilder = func() any

// WireTransformer maps the substrate's INTERNAL envelope into the
// PUBLIC wire payload a client actually receives. Used when an event
// needs to preserve a legacy client-facing payload shape while still
// benefiting from the substrate's device_seq allocation + per-device
// fanout + multi-node routing.
//
// CONTRACT:
//   - Input: the fully-built internal DeviceEvent envelope (with
//     device_seq + event_type + payload + metadata + created_at).
//     The concrete payload type lives in envelope.Payload (any); the
//     transformer type-asserts to its event-specific struct.
//   - Output: the WIRE payload the client receives. Returning nil
//     skips the emit for that device (logged at WARN; defensive
//     against type-assertion failures).
//
// The transformer is responsible for the full outer wire shape —
// typically `response.Success(<wireEventName>, <typedDataStruct>)`
// to produce the project-standard {event, status, data} envelope.
// The substrate doesn't add any wrapping on top.
type WireTransformer func(envelope deviceevent.DeviceEvent) any

// DispatchOptions tunes a single dispatch call. Pass nil for the
// substrate-default behavior:
//
//   - Wire shape: response.Success(string(EventType), <DeviceEvent>)
//     — the project-standard {event, status, data} envelope with the
//     internal substrate envelope inside `data`.
//   - Metadata: none.
//
// Set Transformer when an event needs a different wire payload
// (e.g., preserving a legacy client contract: specific field names,
// flattened structure, omitted fields). The transformer fully
// controls the wire payload; the substrate emits whatever it
// returns.
//
// DEVIATION FROM SPEC (TypeScript): the spec has a `wireEventName`
// option for overriding the Socket.IO channel name. In this Go
// project the Socket.IO channel is fixed to event.MessageChannel
// ("message") per project-wide convention (the client uses
// `socket.on("message", ...)` and routes by the `event` field
// inside the payload). The `event` field is therefore controlled
// by the transformer's `response.Success(<eventName>, ...)` call,
// not by a separate option. One option (Transformer) is sufficient.
type DispatchOptions struct {
	// Transformer rewrites the wire payload. When nil, the substrate
	// emits the default wrapping (response.Success(eventType, envelope)).
	Transformer WireTransformer

	// Metadata is forwarded into the substrate envelope's Metadata
	// field. Unchanged in semantics from the prior signature.
	Metadata map[string]any
}

// Service is the canonical EventDispatcher implementation. Three
// dependencies: the device-event emitter (Socket.IO at the
// infrastructure layer), the sequence allocator, and the logger.
// Nothing else.
type Service struct {
	emit port.DeviceEventEmitter
	seq  *devicesequence.Service
}

// NewService constructs the dispatcher from its dependencies.
func NewService(emit port.DeviceEventEmitter, seq *devicesequence.Service) *Service {
	return &Service{emit: emit, seq: seq}
}

// DispatchToDevice dispatches one event to one device. Fire-and-
// forget: failures are logged and the method returns nil — never
// propagates the error to the caller's business flow.
//
// Allocates one sequence number via DeviceSequenceService.GetNextSeq
// (single Redis INCR). Builds the envelope. Emits to the device's
// room via port.DeviceEventEmitter. The Socket.IO Redis Adapter
// routes the emit across cluster nodes.
//
// Returns nil unless deviceID is empty (defensive — should never
// happen on the established call sites).
func (s *Service) DispatchToDevice(
	ctx context.Context,
	deviceID string,
	eventType deviceevent.EventType,
	payload any,
	options *DispatchOptions,
) error {
	if deviceID == "" {
		return errors.New("event-dispatcher: deviceID is required")
	}

	seq, err := s.seq.GetNextSeq(ctx, deviceID)
	if err != nil {
		// Fire-and-forget: log + swallow. Business flow continues.
		logger.Error("event-dispatcher: sequence allocation failed",
			"category", "DISPATCH",
			"deviceId", deviceID,
			"eventType", string(eventType),
			"error", err.Error(),
		)
		return nil
	}

	envelope := deviceevent.DeviceEvent{
		DeviceSeq: seq,
		EventType: eventType,
		Payload:   payload,
		Metadata:  metadataOf(options),
		CreatedAt: time.Now().UnixMilli(),
	}

	wire, ok := buildWirePayload(envelope, options)
	if !ok {
		logger.Warn("event-dispatcher: transformer returned nil; skipping emit",
			"category", "DISPATCH",
			"deviceId", deviceID,
			"eventType", string(eventType),
		)
		return nil
	}

	if err := s.emit.EmitToRoom(ctx, deviceevent.DeviceRoom(deviceID), wire); err != nil {
		logger.Error("event-dispatcher: emit failed",
			"category", "DISPATCH",
			"deviceId", deviceID,
			"eventType", string(eventType),
			"error", err.Error(),
		)
		return nil
	}
	return nil
}

// DispatchToDevices dispatches ONE logical event to MANY devices,
// each with its OWN payload (E2EE per-device ciphertext fanout).
//
// PERFORMANCE: sequence allocation is batched via the sequence
// service's pipeline path — ONE Redis round-trip for all devices,
// not N. Per-device emits run concurrently (they enqueue to the
// adapter without blocking).
//
// PAYLOAD CONTRACT: payloadBuilders is a per-device map of zero-arg
// functions that build the payload for that device. The builder
// shape allows future phases to skip building for offline-known
// devices without changing the dispatcher API. A device whose
// builder is missing is logged + skipped (defensive — should never
// happen on established call sites).
//
// Fire-and-forget at the batch level (sequence-allocation failure)
// AND at the per-device level (individual emit failure). The
// business flow never crashes because delivery failed.
func (s *Service) DispatchToDevices(
	ctx context.Context,
	deviceIDs []string,
	eventType deviceevent.EventType,
	payloadBuilders map[string]PayloadBuilder,
	options *DispatchOptions,
) error {
	if len(deviceIDs) == 0 {
		return nil
	}

	seqMap, err := s.seq.GetNextSeqBatch(ctx, deviceIDs)
	if err != nil {
		// Fire-and-forget at the batch level: log + return nil.
		// Business flow continues.
		logger.Error("event-dispatcher: batch sequence allocation failed",
			"category", "DISPATCH",
			"deviceCount", len(deviceIDs),
			"eventType", string(eventType),
			"error", err.Error(),
		)
		return nil
	}

	now := time.Now().UnixMilli()
	metadata := metadataOf(options)

	// Per-device emits run concurrently — Socket.IO emits are
	// non-blocking (they enqueue to the adapter); a WaitGroup
	// ensures all per-device emits are attempted before returning.
	// Per-device failure isolation: one device's adapter blip does
	// NOT abort the others.
	var wg sync.WaitGroup
	for _, deviceID := range deviceIDs {
		seq, ok := seqMap[deviceID]
		if !ok {
			logger.Warn("event-dispatcher: missing seq for device",
				"category", "DISPATCH",
				"deviceId", deviceID,
				"eventType", string(eventType),
			)
			continue
		}
		builder, ok := payloadBuilders[deviceID]
		if !ok {
			logger.Warn("event-dispatcher: missing payload builder for device",
				"category", "DISPATCH",
				"deviceId", deviceID,
				"eventType", string(eventType),
			)
			continue
		}

		wg.Add(1)
		go func(deviceID string, seq int64, builder PayloadBuilder) {
			defer wg.Done()
			defer func() {
				if r := recover(); r != nil {
					logger.Error("event-dispatcher: per-device panic recovered",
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
				CreatedAt: now,
			}

			wire, ok := buildWirePayload(envelope, options)
			if !ok {
				logger.Warn("event-dispatcher: transformer returned nil; skipping per-device emit",
					"category", "DISPATCH",
					"deviceId", deviceID,
					"eventType", string(eventType),
				)
				return
			}

			if err := s.emit.EmitToRoom(ctx, deviceevent.DeviceRoom(deviceID), wire); err != nil {
				logger.Error("event-dispatcher: per-device emit failed",
					"category", "DISPATCH",
					"deviceId", deviceID,
					"eventType", string(eventType),
					"error", err.Error(),
				)
			}
		}(deviceID, seq, builder)
	}
	wg.Wait()
	return nil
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
