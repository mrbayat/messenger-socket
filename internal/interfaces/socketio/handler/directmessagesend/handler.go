// Package directmessagesend contains the Socket.IO event handler
// for DIRECT_MESSAGE_SEND. In this phase the handler covers:
//
//   - Decode the payload.
//   - Validate it via DirectMessageSendValidator.
//   - On validation failure: emit a structured ValidationErrorResponse
//     to the originating socket; return nil (handled outcome).
//   - On validation success: build a DirectMessageSendResponseEnvelope.
//   - Guard: if the receiver has blocked the sender → silently drop
//     (no socket response); return nil. Standard messenger semantics —
//     surfacing the block to the sender would leak the receiver's
//     privacy choice via timing-or-content signals.
//   - On block-service error: fail-open (treat as not-blocked) and
//     continue. Block enforcement is a privacy feature; an occasional
//     leaked message during an outage is preferable to chats appearing
//     broken for everyone.
//   - On success: emit the ack envelope ONLY to the originating socket.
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

	"github.com/matfa/api-gateway-websocket/internal/application/port"
	userblocksvc "github.com/matfa/api-gateway-websocket/internal/application/service/userblock"
	"github.com/matfa/api-gateway-websocket/internal/domain/chat/directmessage"
	"github.com/matfa/api-gateway-websocket/internal/domain/event"
	"github.com/matfa/api-gateway-websocket/internal/domain/outbox"
	domainsocketio "github.com/matfa/api-gateway-websocket/internal/domain/socketio"
	socketiohandler "github.com/matfa/api-gateway-websocket/internal/interfaces/socketio/handler"
)

// placeholderSenderUserID is the hardcoded sender id pending the
// auth-session integration. Same TODO style and value as the
// CHAT_JOIN / CHAT_LEAVE / CHAT_TYPING_* placeholders so a single
// grep finds every site to update when auth lands.
//
// TODO(auth): replace placeholderSenderUserID with the value from
// the authenticated socket session.
const placeholderSenderUserID = "test-user"

// Handler implements handler.Registrar for DIRECT_MESSAGE_SEND.
// Stateless beyond its injected dependencies:
//
//   - validator  — fails fast on malformed payloads
//   - builder    — assembles the success-path acknowledgment envelope
//                  (generates the server-side UUIDv7 messageId ONCE
//                  per request; the same id is reused for the
//                  receiver-side delivery fan-out below)
//   - emit       — single-socket emit (validation-error + success-ack)
//   - userBlocks — block-list lookup; one Redis round-trip on the
//                  privacy-sensitive guard
//   - outbox     — outbox-row writer (port.OutboxRepository). Called
//                  AFTER block-check, BEFORE any realtime emit. The
//                  durability barrier: persistence failure aborts
//                  the handler so the sender sees
//                  INTERNAL_SERVER_ERROR instead of a successful ack
//                  for a message that wasn't recorded. The existing
//                  distributed outbox processor picks the row up and
//                  publishes to Kafka asynchronously.
//   - dispatcher — per-device delivery fan-out to the receiver. One
//                  emit per device with per-device ciphertext on a
//                  per-device room. Best-effort; per-device failures
//                  are isolated inside the dispatcher.
//   - unread     — async unread-counter maintenance. Submits the
//                  IsActive check + IncrementUnread call to the
//                  shared AsyncRunner so the realtime path never
//                  waits on Redis. Process returns immediately;
//                  the actual work runs on a worker goroutine.
//   - senderSync — sender multi-device sync placeholder. Today a
//                  no-op (empty struct, returns nil); the contract
//                  is locked here so the future implementation
//                  phase is additive. Wired into the handler flow
//                  between unread and the sender ack — mirrors the
//                  receiver dispatcher's position relative to the
//                  ack ("server does the work, then confirms").
//   - responder  — INTERNAL_SERVER_ERROR emitter consumed by the
//                  WithErrorRecovery wrapper at Bind time. NOT used
//                  by handle() directly — the wrapper is the only
//                  call site (centralisation mandate).
type Handler struct {
	validator  directmessage.DirectMessageSendValidator
	builder    directmessage.DirectMessageSendResponseBuilder
	emit       port.Emitter
	userBlocks userblocksvc.UserBlockService
	outbox     port.OutboxRepository
	dispatcher directmessage.DirectMessageDeliveryDispatcher
	unread     directmessage.UnreadProcessor
	senderSync directmessage.SenderDeviceSyncDispatcher
	responder  domainsocketio.InternalErrorResponder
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
	responder domainsocketio.InternalErrorResponder,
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
		responder:  responder,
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
	wrapped := socketiohandler.WithErrorRecovery(h.handle, h.responder, h.Event())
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
		// Could not unmarshal into the DTO at all — surface a single
		// structural error rather than a stack of field-level
		// "required" failures (those would be misleading; the bytes
		// were never parseable). Handled outcome → return nil.
		h.emitError(ctx, socketID, []directmessage.ValidationError{{
			Field:   "payload",
			Code:    directmessage.ErrCodeInvalidStruct,
			Message: "could not decode payload",
		}})
		return nil
	}

	if errs := h.validator.Validate(payload); len(errs) > 0 {
		h.emitError(ctx, socketID, errs)
		return nil
	}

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
	// (placeholderSenderUserID, the blocked) to their block list?".
	// UserBlockService.IsBlocked's parameter order is
	// (blockerID, blockedID); the call below honours that.
	//
	// On block: silent drop. No ack, no error envelope, no
	// MESSAGE_BLOCKED-style event. Standard messenger behaviour;
	// the sender's optimistic-send timeout will eventually mark
	// the message undelivered. Surfacing the block (via ack
	// absence vs. ack presence) is what an explicit emit would
	// do; we avoid that.
	//
	// On block-service error: fail-OPEN — treat as not blocked
	// and continue. Block enforcement is a privacy feature, not
	// a security gate; an occasional message leak during a real
	// outage is preferable to chats appearing broken for every
	// legitimate send during the same outage. TODO(observability)
	// the failure so we can detect a chronic outage and revisit
	// the policy if needed.
	blocked, blockErr := h.userBlocks.IsBlocked(ctx, payload.ReceiverUserID, placeholderSenderUserID)
	if blockErr != nil {
		// TODO(observability): log + metric the block-service failure.
		// Fall through to the dispatcher + ack emit (fail-open).
	} else if blocked {
		// TODO(observability): increment a "blocked_send_dropped" counter.
		return nil
	}

	// Durability barrier. Persist an outbox row BEFORE any realtime
	// emit so the message is recoverable even if the gateway crashes
	// mid-flow. The distributed outbox processor (FOR UPDATE SKIP
	// LOCKED claim, existing infrastructure) picks the row up and
	// publishes to Kafka asynchronously — no producer call from this
	// handler.
	//
	// Failure handling is fail-CLOSED: any error from Save returns a
	// non-nil error from handle(), which WithErrorRecovery translates
	// into INTERNAL_SERVER_ERROR for the sender. The sender's client
	// retries (or surfaces "send failed" to the user); we do NOT
	// proceed to deliver realtime to the receiver, because then the
	// receiver would see a message that has no durable record — the
	// worst failure shape for a chat product.
	//
	// Aggregate id = envelope.Data.MessageID (the server-generated
	// UUIDv7). Single source of truth: the sender's ack, the
	// receiver's delivery payload, and this outbox row all reference
	// the same id. The outbox row's OWN id is a fresh UUIDv7 — if
	// a retry path ever re-publishes the same message (same
	// aggregate id), it produces a distinct row, and consumer-side
	// dedup-by-aggregate_id catches the duplicate without a primary
	// key conflict here.
	outboxPayload := directmessage.DirectMessageOutboxPayload{
		MessageID:        envelope.Data.MessageID,
		MessageType:      payload.MessageType,
		ReplyToMessageID: payload.ReplyToMessageID,
		IsForward:        payload.IsForward,
		ChatID:           payload.ChatID,
		Timestamp:        payload.Timestamp,
		ReceiverUserID:   payload.ReceiverUserID,
		SenderUserID:     placeholderSenderUserID,
		Devices:          payload.Devices,
	}
	payloadBytes, err := json.Marshal(outboxPayload)
	if err != nil {
		// Marshaling a well-typed Go struct shouldn't realistically
		// fail (no infinities, no cycles), but if it does the right
		// move is to surface it — the alternative is silently dropping
		// the message.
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
		// TODO(observability): log + metric outbox-insert failure.
		// Surface as non-nil so WithErrorRecovery emits
		// INTERNAL_SERVER_ERROR to the sender. The realtime emits
		// below DO NOT run when persistence failed.
		return fmt.Errorf("direct-message-send: persist outbox: %w", err)
	}

	// Per-device delivery fan-out. Ordering note: delivery happens
	// BEFORE the sender ack — the natural mental model is "the
	// server does the work, then confirms." The outbox row above is
	// the durable record; the realtime emits below are best-effort
	// layered on top.
	//
	// The dispatcher's contract is best-effort: per-device emit
	// failures are isolated inside Dispatch (logged + continued),
	// so the handler ignores the return value. A non-nil return
	// would route through WithErrorRecovery and surface
	// INTERNAL_SERVER_ERROR to the sender — wrong for a single
	// device's transient adapter blip.
	//
	// MessageID is reused from envelope.Data.MessageID — the SAME
	// server-generated UUIDv7 that the sender sees in their ack,
	// so both sides correlate by one id. The dispatcher must NOT
	// regenerate it.
	_ = h.dispatcher.Dispatch(ctx, directmessage.DeliveryDispatchInput{
		MessageID:        envelope.Data.MessageID,
		MessageType:      payload.MessageType,
		ReplyToMessageID: payload.ReplyToMessageID,
		IsForward:        payload.IsForward,
		ChatID:           payload.ChatID,
		Timestamp:        payload.Timestamp,
		ReceiverUserID:   payload.ReceiverUserID,
		SenderUserID:     placeholderSenderUserID,
		Devices:          payload.Devices,
	})

	// Submit async unread processing. Non-blocking: the call returns
	// immediately after the shared AsyncRunner enqueues the closure.
	// The actual IsActive lookup and IncrementUnread happen on a
	// worker goroutine with its own bounded context (derived from
	// the application's long-lived context, NOT from `ctx` here —
	// the unread work must outlive the handler return).
	//
	// Placed BEFORE the sender ack so any panic in the synchronous
	// part of Process is caught by WithErrorRecovery before the ack
	// goes out (defence in depth — the synchronous part is just a
	// channel send, but ordering it before the ack costs nothing).
	h.unread.Process(ctx, payload.ChatID, payload.ReceiverUserID)

	// Sender multi-device sync — placeholder; the body is currently
	// a no-op (returns nil). Wired now so the integration contract
	// is locked; the implementation lands in a future phase.
	//
	// Position: AFTER receiver delivery + unread, BEFORE sender ack.
	// Mirrors the receiver-delivery-before-ack ordering ("server
	// does the work, then confirms"). When the placeholder gains a
	// real implementation, any panic in it is caught by
	// WithErrorRecovery before the ack goes out — consistent UX.
	//
	// Error ignored (`_ = ...`) consistent with the receiver
	// dispatcher's call site: a per-device fan-out failure is not
	// the sender's problem. The placeholder always returns nil today;
	// keeping the call-site shape (ignore error) means the future
	// implementation inherits the same posture without revisiting
	// every caller.
	_ = h.senderSync.Dispatch(ctx, directmessage.SenderDeviceSyncInput{
		MessageID:        envelope.Data.MessageID,
		MessageType:      payload.MessageType,
		ReplyToMessageID: payload.ReplyToMessageID,
		IsForward:        payload.IsForward,
		ChatID:           payload.ChatID,
		Timestamp:        payload.Timestamp,
		ReceiverUserID:   payload.ReceiverUserID,
		SenderUserID:     placeholderSenderUserID,
		// TODO(auth): populate OriginatingDeviceID from the
		// authenticated socket session. Empty today; the future
		// sender-sync implementation will be reached only after
		// auth lands, so empty is a safe placeholder.
		OriginatingDeviceID: "",
		Devices:             payload.Devices,
	})

	// TODO(observability): increment a "validated+delivered+acked" counter.
	_ = h.emit.EmitToSocket(ctx, socketID, envelope)
	return nil
}

// emitError sends the structured ValidationErrorResponse straight
// to the originating socket. The response shape is intentionally
// distinct from the project's standard ResponsePayload[T] envelope
// — DIRECT_MESSAGE_SEND's spec requires errors[] at the wire's top
// level, not nested inside data. Documented in
// directmessage.ValidationErrorResponse's doc comment.
//
// Errors from EmitToSocket are intentionally swallowed: this is a
// best-effort notify-the-sender path; if the socket has gone away
// there is no point retrying. (Note: the wrapper's recover() runs
// only on panics / non-nil returns; this silently-swallowed emit
// error does NOT trigger INTERNAL_SERVER_ERROR — by design, since
// the situation it indicates is the socket already being gone.)
func (h *Handler) emitError(ctx context.Context, socketID string, errs []directmessage.ValidationError) {
	resp := directmessage.ValidationErrorResponse{
		Event:  event.DirectMessageSend,
		Status: directmessage.StatusError,
		Errors: errs,
	}
	_ = h.emit.EmitToSocket(ctx, socketID, resp)
}

// decode pulls the first event argument out of Socket.IO's
// variadic args and unmarshals it into the DTO. Matches the
// round-trip-through-json pattern used by every other handler in
// this codebase. Returns false on any decode failure so the caller
// surfaces a single structural error rather than partial state.
func decode(args []any) (directmessage.DirectChatMessagePayload, bool) {
	var p directmessage.DirectChatMessagePayload
	if len(args) == 0 {
		return p, false
	}
	raw, err := json.Marshal(args[0])
	if err != nil {
		return p, false
	}
	if err := json.Unmarshal(raw, &p); err != nil {
		return p, false
	}
	return p, true
}
