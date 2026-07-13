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
// PHASE 2 SEMANTICS:
//
//   - Every dispatched event is published to Kafka (topic
//     device-event-store, key=deviceID for partition affinity); a
//     same-process consumer writes it to the Cassandra device_events
//     table. Persistence is the source of truth for offline replay
//     (Phase 3+).
//
//   - The Kafka publish (publishToStore) is now FIRE-AND-FORGET: it runs
//     on a detached background goroutine and the dispatcher does NOT wait
//     on it before emitting. INCR (Redis) is still synchronous (the seq
//     is needed to build the envelope), but persistence and the socket
//     emit then proceed independently.
//
//   - BREAKING vs the prior design: emit NO LONGER gates on persistence.
//     Previously a publish failure SKIPPED the emit to preserve the
//     "if a client has the event, the server has it persisted"
//     invariant. With async publish that invariant is relaxed — the
//     emit always happens; a failed/slow persist is logged and recovered
//     on the background goroutine. A crash (or persist failure) after
//     emit can now leave a receiver holding an event the server never
//     persisted; offline replay would miss it. This is the accepted
//     trade for not blocking delivery on Kafka latency.
//
//   - Cross-device parallelism preserved: each device's emit runs in its
//     own goroutine; the publish is detached on top of that.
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

	"socket-gateway-service/internal/application/response"
	"socket-gateway-service/internal/application/routing/dispatcher"
	"socket-gateway-service/internal/application/service/devicesequence"
	"socket-gateway-service/internal/domain/deviceevent"
	"socket-gateway-service/internal/domain/deviceeventstore"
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

// Service is the canonical EventDispatcher implementation. THREE
// dependencies: the device-event emitter, the sequence allocator, and
// the device-event-store publisher (Phase 2: Kafka → Cassandra).
//
// Realtime emits are ALWAYS delivered straight to the device's room.
// (The former Phase-3 emit-vs-buffer path — hold events while a device
// was replaying, flush at sync-complete — has been removed; offline
// recovery is handled entirely by the Cassandra-backed replay, which
// reads persisted events on reconnect.)
type Service struct {
	dispatch  dispatcher.Dispatcher
	seq       *devicesequence.Service
	publisher Publisher
}

// NewService constructs the dispatcher from its dependencies. The
// publisher's concrete type is provided via DI; the dispatcher
// depends on the local one-method interface above so future
// alternative publishers (a different durability profile, an
// in-memory test double) can substitute without touching this
// constructor.
//
// Delivery uses directed-routing Dispatcher.RouteToDevice (replacing
// DeviceEventEmitter + DeviceRoom).
func NewService(
	dispatch dispatcher.Dispatcher,
	seq *devicesequence.Service,
	publisher Publisher,
) *Service {
	return &Service{
		dispatch:  dispatch,
		seq:       seq,
		publisher: publisher,
	}
}

// DispatchToDevice dispatches one event to one device. Fire-and-
// forget: failures are logged and the method returns nil — never
// propagates the error to the caller's business flow.
//
// PHASE 2 PIPELINE: INCR (sync) → async persist (detached, fire-and-
// forget) → socket emit. The emit no longer waits on or gates on the
// persist (see the BREAKING note in the package doc).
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

	// Phase 2 persistence — ASYNC fire-and-forget. Delivery proceeds
	// immediately and NO LONGER gates on persistence (see the BREAKING
	// note in the package doc).
	s.publishToStoreAsync(ctx, deviceID, userIDFor(options, deviceID), envelope, now)

	wire, ok := buildWirePayload(envelope, options)
	if !ok {
		logger.Warn("event-dispatcher: transformer returned nil; skipping emit",
			"category", "DISPATCH",
			"deviceId", deviceID,
			"eventType", string(eventType),
		)
		return nil
	}

	s.deliver(ctx, userIDFor(options, deviceID), deviceID, envelope, wire)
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
//  3. Persist ASYNC (detached goroutine, fire-and-forget) to the
//     device-event store. The emit does NOT wait on it.
//  4. Apply transformer (or default wrap) and emit to the device's
//     room — regardless of the persist outcome (see the BREAKING note
//     in the package doc).
//
// Cross-device parallelism via the per-device goroutine + WaitGroup
// pattern. The WaitGroup tracks the per-device EMIT goroutines, not the
// detached persist goroutines — DispatchToDevices returns once every
// device has been emitted to; persists complete independently after.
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

			// PHASE 2 STEP: persist the INTERNAL substrate payload
			// (envelope.Payload — the builder's output, NOT the
			// post-transformer wire envelope) to the device-event store.
			// Now ASYNC fire-and-forget: spawned on a detached goroutine,
			// the per-device emit below NO LONGER waits on or gates on it
			// (see the BREAKING note in the package doc).
			s.publishToStoreAsync(ctx, deviceID, userID, envelope, now)

			wire, ok := buildWirePayload(envelope, options)
			if !ok {
				logger.Warn("event-dispatcher: transformer returned nil; skipping per-device emit",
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
	return nil
}

// deliver routes the wire payload to the device's live sessions via
// directed routing (RouteToDevice). It runs AFTER Phase 2
// publishToStoreAsync was spawned, so route failure is best-effort:
// Cassandra still receives the row asynchronously, and the next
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
		logger.Warn("event-dispatcher: skip route; empty userID",
			"category", "DISPATCH",
			"deviceId", deviceID,
			"eventType", string(envelope.EventType),
		)
		return
	}
	if err := s.dispatch.RouteToDevice(ctx, userID, deviceID, wire); err != nil {
		// Persistence already spawned; route failure is best-effort
		// (replay on next client connect will pick up the gap).
		logger.Error("event-dispatcher: route failed (but persist spawned)",
			"category", "DISPATCH",
			"userId", userID,
			"deviceId", deviceID,
			"eventType", string(envelope.EventType),
			"deviceSeq", envelope.DeviceSeq,
			"error", err.Error(),
		)
	}
}

// publishToStoreAsync runs publishToStore on a DETACHED background
// goroutine — fire-and-forget persistence. The dispatcher's delivery path
// neither waits on nor gates on it (see the BREAKING note in the package
// doc: emit no longer depends on persistence success).
//
// context.WithoutCancel keeps ctx's VALUES (tracing/correlation) but
// detaches CANCELLATION, so the publish is not killed when the
// request-scoped ctx is cancelled right after delivery returns. A
// recover() guards the goroutine so a panic in the publish path cannot
// take down the process; publishToStore already logs its own failures, so
// the return value is discarded here.
//
// The envelope is passed by value (DeviceEvent copy); its Payload is read
// (json.Marshal) here and READ (transformer) on the delivery path — both
// read-only, so the concurrent access is safe.
func (s *Service) publishToStoreAsync(
	ctx context.Context,
	deviceID, userID string,
	envelope deviceevent.DeviceEvent,
	now time.Time,
) {
	bgCtx := context.WithoutCancel(ctx)
	go func() {
		defer func() {
			if r := recover(); r != nil {
				logger.Error("event-dispatcher: async publishToStore panic recovered",
					"category", "DISPATCH",
					"subCategory", "DEVICE_EVENT_STORE",
					"deviceId", deviceID,
					"eventType", string(envelope.EventType),
					"deviceSeq", envelope.DeviceSeq,
					"panic", fmt.Sprintf("%v", r),
				)
			}
		}()
		_ = s.publishToStore(bgCtx, deviceID, userID, envelope, now)
	}()
}

// publishToStore serializes the internal payload and publishes the
// device-event-store Message. Returns true when the event is persisted (or
// intentionally skipped for a missing userID), false on a marshal/publish
// failure. The return value is now informational only — the sole caller
// (publishToStoreAsync) runs detached and discards it; delivery no longer
// gates on persistence.
//
// userID may be empty (DeviceUserIDs lacks an entry for this
// device) — in that case the publish is SKIPPED (we can't persist
// a row without a user_id). This preserves the Phase 1 fire-and-forget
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
		// Marshal failure on the internal payload — programmer error
		// (the payload struct should always be JSON-encodable). Log +
		// return false (not persisted). The emit already happened (or
		// will) on the delivery path — persistence is now best-effort.
		logger.Error("event-dispatcher: internal payload marshal failed; not persisted",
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
		// Kafka publish failed — return false (not persisted). The
		// publisher already logged the failure with full context. The
		// emit is unaffected (delivery no longer gates on persistence);
		// the gap is recovered by the client's next reconnect replay
		// only if the event was in fact persisted elsewhere — see the
		// BREAKING note in the package doc.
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
