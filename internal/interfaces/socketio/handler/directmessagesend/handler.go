// Package directmessagesend contains the Socket.IO event handler
// for DIRECT_MESSAGE_SEND. The orchestration is:
//
//  1. Decode → BAD_REQUEST on failure.
//
//  2. Validate → BAD_REQUEST on failure (validator's err is
//     observability-only; never reaches the wire).
//
//  3. Build envelope (server messageId + bucket; computed exactly
//     once per request, before the block check so retries don't
//     regenerate ids).
//
//  4. Block check (UserBlockService.IsBlocked, fail-OPEN on error).
//
//     5a. BLOCKED branch (receiver has blocked sender):
//     - Run sender-device sync (sender's OTHER devices still need
//     to see "you sent this").
//     - Emit ack to the originating socket (block is invisible to
//     sender per messenger UX convention — silent-drop would
//     cause the sender's client to time out).
//     - SKIP receiver delivery, unread, and outbox. No downstream
//     consumer learns of the attempt; receiver sees nothing.
//
//     5b. NON-BLOCKED branch:
//     - Persist outbox row — durability barrier. Failure →
//     INTERNAL_SERVER_ERROR via WithErrorRecovery; the sender's
//     client retries.
//     - Emit ack to the originating socket. The durable record
//     now exists; safe to confirm.
//     - Fire post-ack fan-out (receiver delivery, unread,
//     sender sync) — best-effort, doesn't gate the ack.
//
// The ordering invariant: persistence completes before
// acknowledgment; acknowledgment completes before fan-out. The
// sender's perceived latency is therefore validate + persist + ack
// only — fan-out runs after the sender's client already saw success.
//
// Both ack and validation-error emits target the originating socket
// via EmitToSocket — NOT the user's personal room (which would
// deliver to every device the sender has connected).
//
// Handler-recovery contract: handle() returns nil for ALL of the
// above (every outcome is handled here). Non-nil is reserved for
// genuinely unexpected failures (programming bugs, panics caught
// upstream by WithErrorRecovery). The wrapper translates non-nil /
// panic into INTERNAL_SERVER_ERROR — see
// internal/interfaces/socketio/handler/recovery.go.
//
// Business processing (outbox publish + receiver-side fan-out)
// is OUT OF SCOPE this phase and lands AFTER the ack emit in a
// future phase.
package directmessagesend

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/google/uuid"
	"github.com/zishang520/socket.io/v2/socket"

	"socket-gateway-service/internal/application/port"
	userblocksvc "socket-gateway-service/internal/application/service/userblock"
	"socket-gateway-service/internal/application/socketsession"
	"socket-gateway-service/internal/domain/chat/directmessage"
	"socket-gateway-service/internal/domain/event"
	"socket-gateway-service/internal/domain/outbox"
	domainsocketio "socket-gateway-service/internal/domain/socketio"
	socketiohandler "socket-gateway-service/internal/interfaces/socketio/handler"
)

// Handler implements handler.Registrar for DIRECT_MESSAGE_SEND.
// Stateless beyond its injected dependencies:
//
//   - validator  — fails fast on malformed payloads
//   - builder    — assembles the success-path acknowledgment envelope
//     (generates the server-side UUIDv7 messageId ONCE
//     per request; the same id is reused for the
//     receiver-side delivery fan-out below)
//   - emit       — single-socket emit (validation-error + success-ack)
//   - userBlocks — block-list lookup; one Redis round-trip on the
//     privacy-sensitive guard
//   - outbox     — outbox-row writer (port.OutboxRepository). Called
//     AFTER block-check, BEFORE any realtime emit. The
//     durability barrier: persistence failure aborts
//     the handler so the sender sees
//     INTERNAL_SERVER_ERROR instead of a successful ack
//     for a message that wasn't recorded. The existing
//     distributed outbox processor picks the row up and
//     publishes to Kafka asynchronously.
//   - dispatcher — per-device delivery fan-out to the receiver. One
//     emit per device with per-device ciphertext on a
//     per-device room. Best-effort; per-device failures
//     are isolated inside the dispatcher.
//   - unread     — async unread-counter maintenance. Submits the
//     IsActive check + IncrementUnread call to the
//     shared AsyncRunner so the realtime path never
//     waits on Redis. Process returns immediately;
//     the actual work runs on a worker goroutine.
//   - senderSync — sender multi-device sync placeholder. Today a
//     no-op (empty struct, returns nil); the contract
//     is locked here so the future implementation
//     phase is additive. Wired into the handler flow
//     between unread and the sender ack — mirrors the
//     receiver dispatcher's position relative to the
//     ack ("server does the work, then confirms").
//   - errors     — centralised SocketErrorResponder. Three methods
//     (EmitBadRequest / EmitInternalError /
//     EmitNotFound) all emit the same minimal envelope
//     ({event, status: "error", data: {}}). Used here
//     directly for decode + validation failures
//     (BAD_REQUEST), and indirectly via the
//     WithErrorRecovery wrapper for panics / unexpected
//     returns (INTERNAL_SERVER_ERROR).
type Handler struct {
	validator  directmessage.DirectMessageSendValidator
	builder    directmessage.DirectMessageSendResponseBuilder
	emit       port.Emitter
	userBlocks userblocksvc.UserBlockService
	outbox     port.OutboxRepository
	dispatcher directmessage.DirectMessageDeliveryDispatcher
	unread     directmessage.UnreadProcessor
	senderSync directmessage.SenderDeviceSyncDispatcher
	errors     domainsocketio.SocketErrorResponder
	sessions   socketsession.SocketSessionStore
}

// NewHandler wires the handler from its dependencies.
func NewHandler(
	validator directmessage.DirectMessageSendValidator,
	builder directmessage.DirectMessageSendResponseBuilder,
	emit port.Emitter,
	userBlocks userblocksvc.UserBlockService,
	outboxRepo port.OutboxRepository,
	dispatcher directmessage.DirectMessageDeliveryDispatcher,
	unread directmessage.UnreadProcessor,
	senderSync directmessage.SenderDeviceSyncDispatcher,
	errors domainsocketio.SocketErrorResponder,
	sessions socketsession.SocketSessionStore,
) *Handler {
	return &Handler{
		validator:  validator,
		builder:    builder,
		emit:       emit,
		userBlocks: userBlocks,
		outbox:     outboxRepo,
		dispatcher: dispatcher,
		unread:     unread,
		senderSync: senderSync,
		errors:     errors,
		sessions:   sessions,
	}
}

// Event returns the event-name constant this handler binds to.
func (Handler) Event() string { return event.DirectMessageSend }

// Bind installs the listener on s. The inner handle() method is
// wrapped by WithErrorRecovery so any panic or unexpected non-nil
// return translates into an INTERNAL_SERVER_ERROR emit to the
// originating socket — no `defer recover()` inside handle()
// itself; centralisation lives in the wrapper.
func (h *Handler) Bind(s *socket.Socket) {
	socketID := string(s.Id())
	wrapped := socketiohandler.WithErrorRecovery(h.handle, h.errors, h.Event())
	s.On(h.Event(), func(args ...any) {
		_ = wrapped(context.Background(), socketID, args)
	})
}

// handle is the inner handler body. Returns nil for every HANDLED
// outcome (success, validation rejection, block rejection); reserve
// non-nil for unexpected failures (the wrapper will translate them
// into INTERNAL_SERVER_ERROR). Today no code path returns non-nil —
// all outcomes are explicitly handled inline — but the signature is
// in place so future code paths (e.g., outbox-write failure in a
// later phase) can surface unexpected errors cleanly.
func (h *Handler) handle(ctx context.Context, socketID string, args []any) error {
	payload, decodeOK := decode(args)

	if !decodeOK {
		// Could not unmarshal into the DTO — client's bug. Wire
		// response is the categorical BAD_REQUEST (data: {}); no
		// detail about why decoding failed leaves the server.
		// Handled outcome → return nil.
		//
		// TODO(observability): log the decode failure server-side
		// (event=DIRECT_MESSAGE_SEND, socket=socketID) so a chronic
		// client-side schema drift is detectable.
		_ = h.errors.EmitBadRequest(ctx, socketID)
		return nil
	}
	if err := h.validator.Validate(payload); err != nil {
		// Validator's err carries per-field detail for server-side
		// diagnostics. NEVER forwarded to the wire — the client
		// receives the categorical BAD_REQUEST with data: {}.
		//
		// TODO(observability): log err here (event, socket, err)
		// at INFO so the field-level reasoning is searchable in
		// logs without ever appearing on the wire.
		_ = err
		_ = h.errors.EmitBadRequest(ctx, socketID)
		return nil
	}

	// Identity from the per-socket session store. Auth middleware
	// guarantees an entry by the time this runs; defensive !ok
	// branch returns nil silently (the middleware already emitted
	// ACCESS_DENIED; we don't double-emit).
	session, ok := h.sessions.Get(socketID)
	if !ok {
		return nil
	}
	senderUserID := session.UserID
	senderDeviceID := session.DeviceID

	// Build the success envelope BEFORE the block check so the
	// messageId / bucket are computed exactly once per request.
	// (If the block check rejects we discard the envelope — wasted
	// UUID + small map allocation — which is preferable to
	// generating ids after the block check and risking duplicate
	// generation if a future code path retries.)
	envelope := h.builder.Build(payload)

	// Block-validation guard.
	//
	// Direction (read carefully): we are asking "has the RECEIVER
	// (p.ReceiverUserID, the blocker) added the SENDER
	// (senderUserID, the blocked) to their block list?".
	// UserBlockService.IsBlocked's parameter order is
	// (blockerID, blockedID); the call below honours that.
	//
	// On block-service error: fail-OPEN — treat as not blocked.
	// Block enforcement is a privacy feature, not a security gate;
	// an occasional leak during a real outage is preferable to
	// every legitimate send during the same outage appearing
	// broken to the user.
	// TODO(observability): log + metric the block-service failure
	// so a chronic outage is detectable.
	blocked, blockErr := h.userBlocks.IsBlocked(ctx, payload.ReceiverUserID, senderUserID)
	if blockErr != nil {
		blocked = false
	}

	if blocked {
		// BLOCKED branch.
		//
		// Receiver-side work (outbox + delivery + unread) is
		// skipped — no downstream consumer should learn of the
		// attempt and the receiver must not see the message
		// (privacy guarantee).
		//
		// Sender-side sync STILL runs because the sender's OTHER
		// devices need to see "you sent this" — they're the
		// sender's own devices, the receiver's block does not
		// apply to them. Today the dispatcher is a placeholder
		// no-op; the integration point is preserved so the
		// future real implementation reaches sender devices on
		// block too.
		//
		// The ack STILL emits — same wire shape as a successful
		// non-blocked send. Suppressing the ack would leak the
		// block to the sender via timing (their client would
		// time out instead of receiving a normal response). The
		// "block is invisible to sender" semantic matches
		// WhatsApp / Signal / iMessage behavior.
		//
		// TODO(observability): increment a "blocked_send_silenced"
		// counter so chronic abusive-sender patterns are visible
		// to operations (NEVER to the sender).
		_ = h.senderSync.Dispatch(ctx, h.buildSenderSyncInput(envelope, payload, senderUserID, senderDeviceID))
		_ = h.emit.EmitToSocket(ctx, socketID, envelope)
		return nil
	}

	// NON-BLOCKED branch.
	//
	// 1) Persist outbox — durability barrier. The sender's ack must
	//    NOT precede the durable record: a server crash between ack
	//    and persist would lose a message the sender's client
	//    believes was accepted.
	if err := h.persistOutbox(ctx, envelope, payload, senderUserID); err != nil {
		// TODO(observability): log + metric outbox-insert failure.
		// Non-nil return routes through WithErrorRecovery and emits
		// INTERNAL_SERVER_ERROR — the sender's client retries.
		return err
	}

	// 2) Sender ack — durable record exists; safe to confirm.
	//    Emit failures here are post-persist (message IS durable)
	//    but pre-fan-out: the outbox processor will publish
	//    regardless; the sender's client retries the un-acked
	//    request, producing a duplicate outbox row keyed on the
	//    same aggregate_id, which the downstream consumer dedups.
	//
	//    Returning the error surfaces it via WithErrorRecovery so
	//    observability sees the post-persist ack failure; the
	//    user-visible outcome (no ack received) is identical
	//    whether we return nil or err here, but the diagnostic
	//    trail is better with err.
	//
	// TODO(observability): increment a "ack_emit_failed_post_persist"
	// counter on emit errors so chronic socket-disconnect mid-request
	// patterns are visible.
	if err := h.emit.EmitToSocket(ctx, socketID, envelope); err != nil {
		return fmt.Errorf("direct-message-send: emit ack: %w", err)
	}

	// 3) Post-ack fan-out — best-effort, doesn't gate the sender's
	//    perceived completion. The sender's client already saw the
	//    ack; anything below runs after.
	h.dispatchAsyncFanout(ctx, envelope, payload, senderUserID, senderDeviceID)

	return nil
}

// persistOutbox writes one durable outbox row for the message.
// Status is set inside the repository's SQL ('PENDING'); the
// distributed outbox processor (FOR UPDATE SKIP LOCKED claim,
// existing infrastructure) picks the row up and publishes to Kafka
// asynchronously — no producer call from here.
//
// Aggregate id = envelope.Data.MessageID (the server-generated
// UUIDv7). Single source of truth: the sender's ack, the receiver's
// delivery payload, and this outbox row all reference the same id.
// The outbox row's OWN id is a fresh UUIDv7 — a retry path that
// re-publishes the same message produces a distinct row keyed by
// the same aggregate id, and consumer-side dedup-by-aggregate_id
// catches the duplicate without a primary-key conflict here.
func (h *Handler) persistOutbox(
	ctx context.Context,
	envelope directmessage.DirectMessageSendResponseEnvelope,
	payload directmessage.DirectChatMessagePayload,
	senderUserID string,
) error {
	outboxPayload := directmessage.DirectMessageOutboxPayload{
		MessageID:        envelope.Data.MessageID,
		MessageType:      payload.MessageType,
		ReplyToMessageID: payload.ReplyToMessageID,
		IsForward:        payload.IsForward,
		ChatID:           payload.ChatID,
		Timestamp:        payload.Timestamp,
		ReceiverUserID:   payload.ReceiverUserID,
		SenderUserID:     senderUserID,
		Envelopes:        payload.Envelopes,
	}
	payloadBytes, err := json.Marshal(outboxPayload)
	if err != nil {
		// Marshaling a well-typed Go struct shouldn't realistically
		// fail (no infinities, no cycles), but if it does the right
		// move is to surface it — the alternative is silently
		// dropping the message.
		return fmt.Errorf("direct-message-send: marshal outbox payload: %w", err)
	}
	outboxRowID, err := uuid.NewV7()
	if err != nil {
		return fmt.Errorf("direct-message-send: generate outbox row id: %w", err)
	}
	if err := h.outbox.Save(ctx, outbox.Message{
		ID:          outboxRowID,
		AggregateID: envelope.Data.MessageID,
		Topic:       directmessage.TopicDirectMessages,
		Payload:     payloadBytes,
	}); err != nil {
		return fmt.Errorf("direct-message-send: persist outbox: %w", err)
	}
	return nil
}

// dispatchAsyncFanout runs the post-ack best-effort work:
// receiver delivery, async unread processing, and sender-device
// sync. Sequential dispatch (Shape A) — the concurrency analysis
// is in the package-level doc comment / commit message:
//
//   - Sender-sync is a no-op placeholder today; running it in
//     parallel with receiver-delivery saves zero µs.
//   - The ack already emitted BEFORE this method runs, so post-ack
//     timing is invisible to the sender's perceived latency.
//   - When sender-sync becomes real, its target rooms (sender's
//     other devices) are disjoint from receiver-delivery's;
//     Socket.IO's adapter parallelizes per-room natively.
//   - Goroutine + WaitGroup overhead is real on hot paths
//     (2k extra goroutines/s at 1k msg/s) for marginal gain.
//
// errgroup is the WRONG primitive even if parallelism were chosen:
// its first-error cancellation would cut short whichever dispatch
// is still in flight when the other errors — opposite of the
// best-effort contract each dispatcher was designed with.
//
// Per-dispatcher contracts:
//
//   - delivery.Dispatch — synchronous fan-out across receiver
//     devices; per-device errors isolated inside the dispatcher;
//     return error ignored (best-effort).
//
//   - unread.Process — INTERNALLY ASYNC. The call submits a closure
//     to the shared AsyncRunner and returns immediately. The
//     IsActive lookup + IncrementUnread happen on a worker
//     goroutine with its own bounded context (independent of ctx
//     here; the work must outlive the handler return). Calling it
//     at this position is a no-op-cost ordering choice — placing
//     the call structurally inside the post-ack fan-out makes the
//     "ack does not wait on unread" dependency clear in code, even
//     though it's already true at runtime.
//
//   - senderSync.Dispatch — placeholder; returns nil. The future
//     implementation will fan out to the sender's other devices;
//     same best-effort contract as the receiver dispatcher.
func (h *Handler) dispatchAsyncFanout(
	ctx context.Context,
	envelope directmessage.DirectMessageSendResponseEnvelope,
	payload directmessage.DirectChatMessagePayload,
	senderUserID, senderDeviceID string,
) {
	_ = h.dispatcher.Dispatch(ctx, h.buildDeliveryInput(envelope, payload, senderUserID, senderDeviceID))
	h.unread.Process(ctx, payload.ChatID, payload.ReceiverUserID)
	_ = h.senderSync.Dispatch(ctx, h.buildSenderSyncInput(envelope, payload, senderUserID, senderDeviceID))
}

// buildDeliveryInput assembles the receiver-side fan-out input from
// the validated payload + server-generated envelope. MessageID is
// reused from envelope.Data.MessageID so receiver and sender
// correlate by one id; the dispatcher MUST NOT regenerate it.
//
// senderDeviceID is the authenticated session's DeviceID, carried
// into the dispatcher so every per-device DIRECT_MESSAGE_DELIVERED
// payload identifies WHICH of the sender's devices originated the
// message. Always sourced from session.DeviceID — never from the
// inbound payload (clients cannot supply this).
func (h *Handler) buildDeliveryInput(
	envelope directmessage.DirectMessageSendResponseEnvelope,
	payload directmessage.DirectChatMessagePayload,
	senderUserID, senderDeviceID string,
) directmessage.DeliveryDispatchInput {
	return directmessage.DeliveryDispatchInput{
		MessageID:        envelope.Data.MessageID,
		MessageType:      payload.MessageType,
		ReplyToMessageID: payload.ReplyToMessageID,
		IsForward:        payload.IsForward,
		ChatID:           payload.ChatID,
		Bucket:           envelope.Data.Bucket,
		Timestamp:        payload.Timestamp,
		ReceiverUserID:   payload.ReceiverUserID,
		SenderUserID:     senderUserID,
		SenderDeviceID:   senderDeviceID,
		Envelopes:        payload.Envelopes,
	}
}

// buildSenderSyncInput assembles the sender-side device-sync input.
// Used in BOTH the blocked branch (sender's other devices still
// receive their own message) and the non-blocked post-ack fan-out
// path. Extracted to avoid duplicating the ~9-field literal across
// two call sites that would otherwise drift independently.
//
// OriginatingDeviceID is now populated from the authenticated
// socket session (was empty pre-auth). When sender-sync's real
// implementation lands, it uses this to exclude the originating
// device from the fan-out — preventing a duplicate "you sent this"
// echo to the device that just submitted the request.
func (h *Handler) buildSenderSyncInput(
	envelope directmessage.DirectMessageSendResponseEnvelope,
	payload directmessage.DirectChatMessagePayload,
	senderUserID, senderDeviceID string,
) directmessage.SenderDeviceSyncInput {
	return directmessage.SenderDeviceSyncInput{
		MessageID:           envelope.Data.MessageID,
		MessageType:         payload.MessageType,
		ReplyToMessageID:    payload.ReplyToMessageID,
		IsForward:           payload.IsForward,
		ChatID:              payload.ChatID,
		Bucket:              envelope.Data.Bucket,
		Timestamp:           payload.Timestamp,
		ReceiverUserID:      payload.ReceiverUserID,
		SenderUserID:        senderUserID,
		OriginatingDeviceID: senderDeviceID,
		Envelopes:           payload.Envelopes,
	}
}

// decode pulls the first event argument out of Socket.IO's
// variadic args and unmarshals it into the DTO. Supports JSON objects
// or JSON.stringify (string / []byte). Returns false on any decode
// failure so the caller surfaces a single structural error rather than partial state.
func decode(args []any) (directmessage.DirectChatMessagePayload, bool) {
	var p directmessage.DirectChatMessagePayload
	if len(args) == 0 {
		return p, false
	}
	switch v := args[0].(type) {
	case string:
		if err := json.Unmarshal([]byte(v), &p); err != nil {
			return p, false
		}
		return p, true
	case []byte:
		if err := json.Unmarshal(v, &p); err != nil {
			return p, false
		}
		return p, true
	default:
		raw, err := json.Marshal(v)
		if err != nil {
			return p, false
		}
		if err := json.Unmarshal(raw, &p); err != nil {
			return p, false
		}
		return p, true
	}
}
