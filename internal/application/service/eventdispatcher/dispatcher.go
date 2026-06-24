// Package eventdispatcher is the SOLE entry point for sending
// device events on the substrate. Business services
// (MessageService, ChatService, etc.) MUST call the dispatcher —
// never reach for port.Cache (Redis INCR), port.DeviceEventEmitter
// (Socket.IO emit), or the Socket.IO server directly.
//
// CENTRALIZATION is the whole point: persistence (Phase 2), ACK
// tracking + offline replay (Phase 3+) land HERE — inside the
// dispatcher — without touching business code.
//
// PHASE 2 SEMANTICS (NEW):
//
//   - Every dispatched event is published to Kafka BEFORE it is
//     emitted to the device's socket room. The Kafka pipeline
//     (topic device-event-store, key=deviceID for partition
//     affinity) carries the event to a same-process consumer that
//     writes it to the Cassandra device_events table. Persistence
//     is the source of truth for offline replay (Phase 3+).
//
//   - Strict per-device order: INCR (Redis) → Kafka publish →
//     socket emit. Reversing — publishing after emit, or running
//     both in parallel — would create the unrecoverability
//     scenario where a crash between emit and Kafka publish
//     leaves the receiver with the event but no server-side
//     record for replay.
//
//   - Per-device failure isolation: if Kafka publish fails for
//     device X, the socket emit for device X is SKIPPED (no point
//     emitting an event that can't be replayed for offline
//     devices later). Other devices' pipelines proceed
//     independently — one device's Kafka blip does not abort the
//     fanout.
//
//   - Cross-device parallelism preserved: each device's
//     INCR-publish-emit triplet runs in its own goroutine.
//     Per-device serial; cross-device parallel.
//
// PHASE 1 SEMANTICS (PRESERVED):
//
//   - Fire-and-forget at the API level. Dispatch returns nil for
//     every handled outcome; the business flow never crashes
//     because delivery failed.
//
//   - Per-device payloads. Same logical event, DIFFERENT
//     ciphertext per device (E2EE).
//
//   - Sequence allocation is batched (one Redis round-trip for N
//     devices via DeviceSequenceService pipeline).
//
//   - Client wire contracts UNCHANGED. Persistence is invisible to
//     clients — they see exactly what they saw before Phase 2.
package eventdispatcher

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	stdsync "sync"
	"time"

	"socket-gateway-service/internal/application/port"
	"socket-gateway-service/internal/application/response"
	"socket-gateway-service/internal/application/service/devicesequence"
	"socket-gateway-service/internal/application/service/devicesyncsession"
	"socket-gateway-service/internal/domain/deviceevent"
	"socket-gateway-service/internal/domain/deviceeventstore"
	"socket-gateway-service/internal/domain/devicesync"
	"socket-gateway-service/pkg/logger"
)

// PayloadBuilder defers payload construction until dispatch time.
type PayloadBuilder = func() any

// WireTransformer maps the substrate's INTERNAL envelope into the
// PUBLIC wire payload a client actually receives.
type WireTransformer func(envelope deviceevent.DeviceEvent) any

// Publisher is the Kafka publish interface the dispatcher depends
// on. Declared as a one-method interface here (rather than importing
// the concrete deviceeventstorepublisher.Service) to keep the
// dispatcher decoupled from the publisher's package — the dispatcher
// just needs "publish one device-event-store message"; the
// deviceeventstorepublisher service implements that shape, and the
// Wire DI provides the binding.
//
// Exported so the Wire DI can bind it to the concrete implementation
// without touching the dispatcher's import set.
type Publisher interface {
	Publish(ctx context.Context, msg deviceeventstore.Message) error
}

// DispatchOptions tunes a single dispatch call. Pass nil for the
// substrate-default behavior (no transformer, no metadata, no
// per-device user-IDs — but note that DeviceUserIDs is REQUIRED
// in Phase 2 for callers of DispatchToDevices that want
// persistence; passing nil options effectively suppresses
// persistence for that call. The DispatchToDevices loop handles
// the empty-map case by logging a warning and skipping the Kafka
// publish for that device — wire emit still happens. This keeps
// the substrate's fire-and-forget contract intact while making
// the missing-user-ID case observable).
type DispatchOptions struct {
	// Transformer rewrites the wire payload. When nil, the substrate
	// emits the default wrapping (response.Success(eventType, envelope)).
	Transformer WireTransformer

	// Metadata is forwarded into the substrate envelope's Metadata
	// field. Unchanged in semantics from the Phase 1 signature.
	Metadata map[string]any

	// DeviceUserIDs maps target deviceID → owning userID. REQUIRED
	// for Phase 2 persistence: the device_events Cassandra row
	// needs user_id, and the dispatcher pulls it from this map.
	// Same key set as the payloadBuilders map (one userID per
	// target device).
	//
	// For the common case where every device in a dispatch belongs
	// to the same user (most dispatchers — receiver fanout uses
	// receiverUserID; companion fanout uses senderUserID), use the
	// UniformDeviceUserIDs helper to build the map in one line.
	//
	// For dual-user dispatchers (e.g., delete-for-everyone, which
	// fans out to BOTH receiver devices AND sender-companion
	// devices in a single call), build the map per-device in the
	// dispatcher's existing envelope-iteration loop.
	//
	// A missing entry for a target deviceID is non-fatal: the
	// dispatcher logs a warning, skips the Kafka publish for that
	// device (no persistence), and STILL emits to its socket
	// (Phase 1 fire-and-forget semantics preserved). This is
	// observable degradation, not silent failure.
	DeviceUserIDs map[string]string
}

// UniformDeviceUserIDs builds a per-device userID map for the
// common case where every target device belongs to the same user.
// Use at call sites where the dispatch is single-user (most of
// them):
//
//	options := &eventdispatcher.DispatchOptions{
//	    Transformer:   myTransformer,
//	    DeviceUserIDs: eventdispatcher.UniformDeviceUserIDs(deviceIDs, userID),
//	}
//
// Dual-user dispatchers build the map per-device in their own
// loop; don't use this helper there.
func UniformDeviceUserIDs(deviceIDs []string, userID string) map[string]string {
	m := make(map[string]string, len(deviceIDs))
	for _, d := range deviceIDs {
		m[d] = userID
	}
	return m
}

// Service is the canonical EventDispatcher implementation. FIVE
// dependencies after the Phase 3 refactor: the device-event
// emitter, the sequence allocator, the device-event-store
// publisher (Phase 2: Kafka → Cassandra), the sync-session
// manager (Phase 3: emit-vs-buffer state lookup), and the logger.
type Service struct {
	emit         port.DeviceEventEmitter
	seq          *devicesequence.Service
	publisher    Publisher
	syncSessions *devicesyncsession.Manager
}

// NewService constructs the dispatcher from its dependencies. The
// publisher's concrete type is provided via DI; the dispatcher
// depends on the local one-method interface above so future
// alternative publishers (a different durability profile, an
// in-memory test double) can substitute without touching this
// constructor.
func NewService(
	emit port.DeviceEventEmitter,
	seq *devicesequence.Service,
	publisher Publisher,
	syncSessions *devicesyncsession.Manager,
) *Service {
	return &Service{
		emit:         emit,
		seq:          seq,
		publisher:    publisher,
		syncSessions: syncSessions,
	}
}

// DispatchToDevice dispatches one event to one device. Fire-and-
// forget: failures are logged and the method returns nil — never
// propagates the error to the caller's business flow.
//
// PHASE 2 PIPELINE: INCR → Kafka publish → socket emit. Kafka
// publish failure SKIPS the socket emit (consistent with the
// per-device semantics in DispatchToDevices).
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
		logger.Error("event-dispatcher: sequence allocation failed",
			"category", "DISPATCH",
			"deviceId", deviceID,
			"eventType", string(eventType),
			"error", err.Error(),
		)
		return nil
	}

	now := time.Now()
	envelope := deviceevent.DeviceEvent{
		DeviceSeq: seq,
		EventType: eventType,
		Payload:   payload,
		Metadata:  metadataOf(options),
		CreatedAt: now.UnixMilli(),
	}

	// Phase 2 publish — BEFORE emit. Failure skips the emit (see
	// DispatchToDevices for the full rationale).
	if !s.publishToStore(ctx, deviceID, userIDFor(options, deviceID), envelope, now) {
		return nil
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

	s.deliverOrBuffer(ctx, deviceID, envelope, wire, options)
	return nil
}

// DispatchToDevices dispatches ONE logical event to MANY devices,
// each with its OWN payload (E2EE per-device ciphertext fanout).
//
// PHASE 2 PER-DEVICE PIPELINE:
//
//  1. Read pre-allocated device_seq from seqMap (batched INCR
//     already happened upstream of the loop).
//  2. Build the substrate envelope (DeviceEvent with seq + type +
//     payload + metadata + created_at).
//  3. Publish to Kafka (topic device-event-store, key=deviceID).
//  4. On publish failure: log, SKIP this device's emit, return.
//     Other devices' goroutines proceed independently.
//  5. On publish success: apply transformer (or default wrap), emit
//     to the device's room.
//
// Cross-device parallelism via the per-device goroutine + WaitGroup
// pattern (preserved from Phase 1). Per-device ordering preserved
// implicitly: each device's goroutine runs publish-then-emit
// sequentially within itself; cross-device interleaving is
// irrelevant because Kafka's per-key ordering (key=deviceID) +
// Cassandra's clustering (device_seq ASC) handle the per-device
// stream natively.
//
// Fire-and-forget at the batch level (sequence-allocation failure)
// AND at the per-device level (individual publish or emit failure).
// The business flow never crashes because delivery failed.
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
		// Business flow continues. Persistence and emit both
		// implicitly skipped (we have no sequence numbers to
		// publish with).
		logger.Error("event-dispatcher: batch sequence allocation failed",
			"category", "DISPATCH",
			"deviceCount", len(deviceIDs),
			"eventType", string(eventType),
			"error", err.Error(),
		)
		return nil
	}

	now := time.Now()
	createdAtMs := now.UnixMilli()
	metadata := metadataOf(options)

	var wg stdsync.WaitGroup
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

		userID := userIDFor(options, deviceID)

		wg.Add(1)
		go func(deviceID, userID string, seq int64, builder PayloadBuilder) {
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
				CreatedAt: createdAtMs,
			}

			// PHASE 2 STEP: Kafka publish BEFORE socket emit. The
			// persisted payload is the INTERNAL substrate payload
			// (envelope.Payload — the builder's output), NOT the
			// post-transformer wire envelope. Persistence is the
			// source of truth; the wire shape is transport.
			//
			// On publish failure, log + SKIP this device's emit.
			// The cross-device WaitGroup still completes (other
			// goroutines proceed independently). This is the
			// unrecoverability defense: if the receiver got the
			// event but the server has no record, future offline-
			// replay can't reach them — skipping the emit on
			// publish failure preserves the invariant "if a
			// client has the event, the server has it persisted".
			if !s.publishToStore(ctx, deviceID, userID, envelope, now) {
				return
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

			s.deliverOrBuffer(ctx, deviceID, envelope, wire, options)
		}(deviceID, userID, seq, builder)
	}
	wg.Wait()
	return nil
}

// deliverOrBuffer is the Phase 3 emit-vs-buffer decision point:
// look up the target device's runtime sync state; if it's
// SYNCING, append the wire payload to the per-device buffer
// (flushed at sync-complete); if NORMAL (or the device isn't
// known on this node — multi-node case), emit to the device's
// room normally.
//
// CRITICAL ORDERING: this method runs AFTER Phase 2 publishToStore
// (Kafka → Cassandra) completed successfully. Whether the event is
// emitted now (NORMAL) or held for flush (SYNCING), Cassandra
// already has the row — so a buffered event whose flush is
// interrupted by disconnect is still replayable on the next
// reconnect via the standard replay path.
//
// MULTI-NODE TRADE-OFF: the syncSessions lookup is local-node
// only. A device connected to node B receiving an event
// dispatched on node A will find no state entry on node A; this
// method falls through to direct emit. Socket.IO Redis Adapter
// then routes the emit to node B. Node B's runtime state (which
// might be SYNCING) is not consulted on this code path. This is
// acceptable per Phase 3 spec — distributed sync coordination is
// explicitly out of scope.
func (s *Service) deliverOrBuffer(
	ctx context.Context,
	deviceID string,
	envelope deviceevent.DeviceEvent,
	wire any,
	options *DispatchOptions,
) {
	if s.syncSessions != nil {
		if state, ok := s.syncSessions.Get(deviceID); ok && state.State == devicesync.StateSyncing {
			fmt.Println("AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA")
			s.syncSessions.AppendToBuffer(deviceID, devicesync.BufferedEvent{
				DeviceSeq:     envelope.DeviceSeq,
				WireEventName: wireEventNameOf(options, envelope.EventType),
				WirePayload:   wire,
				CreatedAt:     envelope.CreatedAt,
			})
			logger.Debug("event-dispatcher: buffered (device SYNCING)",
				"category", "DISPATCH",
				"deviceId", deviceID,
				"eventType", string(envelope.EventType),
				"deviceSeq", envelope.DeviceSeq,
			)
			return
		}
	}

	fmt.Println("BBBBBBBBBBBBBBBBBBBBBBBBBBBBBBB")
	if err := s.emit.EmitToRoom(ctx, deviceevent.DeviceRoom(deviceID), wire); err != nil {
		// Persistence already succeeded; emit failure is
		// best-effort (replay on next client connect will pick up
		// the gap).
		logger.Error("event-dispatcher: emit failed (but persisted)",
			"category", "DISPATCH",
			"deviceId", deviceID,
			"eventType", string(envelope.EventType),
			"deviceSeq", envelope.DeviceSeq,
			"error", err.Error(),
		)
	}
}

// wireEventNameOf returns the buffered event's wire event name for
// observability. The transformer's output IS the project-standard
// {event, status, data} envelope, so the wire event name is
// embedded in the wire payload itself; we capture EventType as a
// stable string for logging without unwrapping the wire shape.
func wireEventNameOf(_ *DispatchOptions, eventType deviceevent.EventType) string {
	return string(eventType)
}

// publishToStore serializes the internal payload and publishes the
// device-event-store Message. Returns true on success (caller
// proceeds to emit), false on failure (caller SKIPS the emit).
//
// userID may be empty (DeviceUserIDs lacks an entry for this
// device) — in that case the publish is SKIPPED (we can't persist
// a row without a user_id) but the function returns true so the
// emit still proceeds. This preserves the Phase 1 fire-and-forget
// contract for callers that don't (yet) supply DeviceUserIDs;
// migration is gradual without breaking the wire.
func (s *Service) publishToStore(
	ctx context.Context,
	deviceID, userID string,
	envelope deviceevent.DeviceEvent,
	now time.Time,
) bool {
	if userID == "" {
		// Missing userID — observable degradation: log + skip the
		// publish but allow the emit. The persistence row is lost
		// for this device-event pair; the wire delivery proceeds.
		// Callers that want persistence MUST pass DeviceUserIDs.
		logger.Warn("event-dispatcher: missing userID for device; skipping persistence (emit proceeds)",
			"category", "DISPATCH",
			"subCategory", "DEVICE_EVENT_STORE",
			"deviceId", deviceID,
			"eventType", string(envelope.EventType),
			"deviceSeq", envelope.DeviceSeq,
		)
		return true
	}

	payloadBytes, err := json.Marshal(envelope.Payload)
	if err != nil {
		// Marshal failure on the internal payload — programmer
		// error (the payload struct should always be JSON-encodable).
		// Log + SKIP emit so we don't ship an event we can't
		// persist (preserves the unrecoverability invariant).
		logger.Error("event-dispatcher: internal payload marshal failed; skipping device",
			"category", "DISPATCH",
			"subCategory", "DEVICE_EVENT_STORE",
			"deviceId", deviceID,
			"eventType", string(envelope.EventType),
			"deviceSeq", envelope.DeviceSeq,
			"error", err.Error(),
		)
		return false
	}

	msg := deviceeventstore.Message{
		DeviceID:  deviceID,
		UserID:    userID,
		DeviceSeq: envelope.DeviceSeq,
		EventType: string(envelope.EventType),
		Payload:   string(payloadBytes),
		CreatedAt: now.UTC().Format(time.RFC3339Nano),
	}

	if err := s.publisher.Publish(ctx, msg); err != nil {
		// Kafka publish failed — SKIP the emit. The publisher has
		// already logged the failure with full context; this layer
		// just signals the skip-emit decision to the caller.
		return false
	}
	return true
}

// userIDFor returns the userID for a device from options, or "" if
// options or the map is nil. The empty-string case is handled by
// publishToStore (log + skip persistence).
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
