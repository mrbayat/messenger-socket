// Package directmessagedeliveredack contains the Socket.IO event
// handler for DIRECT_MESSAGE_DELIVERED_ACK. The handler is the
// receiver-side acknowledgement endpoint: a receiver's device
// emits this event on receipt of a DIRECT_MESSAGE_DELIVERED, and
// the gateway:
//
//  1. Decodes + validates → BAD_REQUEST on failure (no detail
//     leaks; the validator's error is observability-only).
//
//  2. Emits a local-ACK echo back to the originating socket. Done
//     UNCONDITIONALLY (even for duplicate acks) so the client
//     always gets a structural round-trip confirmation.
//
//  3. Atomically marks the (DELIVERED, chat, message, user) tuple
//     via MessageAckTracker.MarkFirst. The atomicity is the
//     idempotency guarantee — concurrent acks from a user's
//     multiple devices cannot both win "first."
//
//  4. ONLY if first-delivery:
//     a) Broadcast DIRECT_MESSAGE_DELIVERED_CONFIRM to the
//     original sender's personal room (every device of the
//     sender renders "✓✓ delivered").
//     b) Persist a row to the outbox under
//     TopicDirectMessageAcks for downstream consumers
//     (notification service, analytics, delivery-stats
//     pipeline).
//
// Error-mode asymmetry:
//
//   - Redis MarkFirst failure → return non-nil error → wrapper
//     surfaces INTERNAL_SERVER_ERROR. The receiver's client
//     retries; on retry Redis is hopefully back and the marker
//     gets set cleanly.
//
//   - Broadcast failure → best-effort, log and continue. If the
//     sender isn't connected the broadcast naturally goes nowhere;
//     the outbox row below is the durable record that drives
//     downstream "tell the sender on reconnect."
//
//   - Outbox Save failure → log and return nil (NOT return error).
//     The Redis marker is ALREADY set; if we returned the error
//     the client would retry, the retry would see MarkFirst ==
//     false (already marked), and the side effects would be
//     permanently skipped — losing the outbox row forever. Better
//     to record one drop than lose data on every retry.
package directmessagedeliveredack

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"time"

	"github.com/google/uuid"
	"github.com/zishang520/socket.io/v2/socket"

	"socket-gateway-service/internal/application/port"
	"socket-gateway-service/internal/application/socketsession"
	"socket-gateway-service/internal/domain/chat/directmessage"
	"socket-gateway-service/internal/domain/chat/room"
	"socket-gateway-service/internal/domain/event"
	"socket-gateway-service/internal/domain/outbox"
	domainsocketio "socket-gateway-service/internal/domain/socketio"
	socketiohandler "socket-gateway-service/internal/interfaces/socketio/handler"
)

// Handler implements handler.Registrar for
// DIRECT_MESSAGE_DELIVERED_ACK. Stateless beyond its injected
// dependencies:
//
//   - validator — structural validation of the inbound DTO.
//   - emit      — single-socket emit (local-ACK echo) AND multi-
//     room emit (DELIVERED_CONFIRM broadcast to the
//     sender's personal room). Same port; different
//     methods.
//   - tracker   — atomic first-delivery idempotency primitive
//     (Redis SET NX EX behind port.Cache).
//   - outbox    — durable record writer; the existing distributed
//     outbox processor publishes to Kafka asynchronously.
//   - errors    — centralised SocketErrorResponder for the
//     BAD_REQUEST path (and indirectly, via the
//     WithErrorRecovery wrapper, for INTERNAL_SERVER_ERROR
//     on panics / unexpected non-nil returns).
type Handler struct {
	validator directmessage.DirectMessageDeliveredAckValidator
	emit      port.Emitter
	tracker   directmessage.MessageAckTracker
	outbox    port.OutboxRepository
	errors    domainsocketio.SocketErrorResponder
	sessions  socketsession.SocketSessionStore
}

// NewHandler wires the handler from its dependencies.
func NewHandler(
	validator directmessage.DirectMessageDeliveredAckValidator,
	emit port.Emitter,
	tracker directmessage.MessageAckTracker,
	outboxRepo port.OutboxRepository,
	errors domainsocketio.SocketErrorResponder,
	sessions socketsession.SocketSessionStore,
) *Handler {
	return &Handler{
		validator: validator,
		emit:      emit,
		tracker:   tracker,
		outbox:    outboxRepo,
		errors:    errors,
		sessions:  sessions,
	}
}

// Event returns the event-name constant this handler binds to.
func (Handler) Event() string { return event.DirectMessageDeliveredAck }

// Bind installs the listener on s, wrapped by WithErrorRecovery so
// any panic or unexpected non-nil return translates into an
// INTERNAL_SERVER_ERROR emit to the originating socket. No
// `defer recover()` inside handle() itself; centralisation lives
// in the wrapper.
func (h *Handler) Bind(s *socket.Socket) {
	socketID := string(s.Id())
	wrapped := socketiohandler.WithErrorRecovery(h.handle, h.errors, h.Event())
	s.On(h.Event(), func(args ...any) {
		_ = wrapped(context.Background(), socketID, args)
	})
}

// handle is the inner handler body. Returns nil for every HANDLED
// outcome (success, validation rejection, duplicate ack); reserves
// non-nil for genuinely unexpected failures the wrapper should
// translate into INTERNAL_SERVER_ERROR. Specifically:
//
//   - Redis MarkFirst failure: non-nil. Client retries.
//   - All other failure modes (broadcast emit, outbox marshal /
//     uuid / save): nil. Log + continue; the Redis marker is set
//     so a retry would skip side effects entirely.
func (h *Handler) handle(ctx context.Context, socketID string, args []any) error {
	payload, decodeOK := decode(args)
	fmt.Println("directmessagedeliveredack 1111", payload, decodeOK)
	if !decodeOK {
		// TODO(observability): log decode failure server-side.
		_ = h.errors.EmitBadRequest(ctx, socketID)
		return nil
	}

	if err := h.validator.Validate(payload); err != nil {
		// Validator's err carries per-field detail for server-side
		// diagnostics; NEVER forwarded to the wire. Client sees
		// the categorical BAD_REQUEST (data: {}).
		// TODO(observability): log err with event + socket id.
		_ = err
		_ = h.errors.EmitBadRequest(ctx, socketID)
		return nil
	}

	// Receiver identity from the per-socket session store
	// (populated by IDENTIFY, validated per-event by the auth
	// middleware). The receiver who's acking is the OWNER of this
	// socket. The defensive !ok branch covers the disconnect-
	// cleanup race (auth middleware already gated; treat as
	// silent no-op).
	session, ok := h.sessions.Get(socketID)
	if !ok {
		return nil
	}
	receiverUserID := session.UserID
	receiverDeviceID := session.DeviceID
	fmt.Println("directmessagedeliveredack 2222", receiverUserID, receiverDeviceID)
	// Step 1: Local ACK echo to the originating socket. Fires
	// UNCONDITIONALLY — even for duplicate acks. The client's
	// retry logic shouldn't have to distinguish "you're being
	// silently dropped" from "the server already saw this": every
	// ack gets a server response. Emit failures here are
	// best-effort (the client's own ack-retry flow covers it).
	echo := directmessage.DirectMessageDeliveredAckEcho{
		ChatID:    payload.ChatID,
		MessageID: payload.MessageID,
	}
	fmt.Println("directmessagedeliveredack 333", echo)
	if err := h.emit.EmitToSocket(ctx, socketID, ackEnvelope{
		Event: event.DirectMessageDeliveredAck,
		Data:  echo,
	}); err != nil {
		// TODO(observability): log emit failure with messageId.
		// Continue — the idempotency check still needs to run so
		// duplicate-ack accounting stays correct.
		fmt.Fprintf(os.Stderr,
			"direct-message-delivered-ack: echo emit failed: socket=%s message=%s err=%v\n",
			socketID, payload.MessageID, err)
	}

	// Step 2: Atomic first-delivery check + claim. Single Redis
	// round-trip; concurrent acks from the user's multiple devices
	// race here and exactly one wins "first" (the others return
	// false). The atomicity is the entire correctness story —
	// there is intentionally NO separate IsFirst + Mark pair.
	first, err := h.tracker.MarkFirst(
		ctx,
		directmessage.AckTypeDelivered,
		payload.ChatID,
		payload.MessageID,
		receiverUserID,
	)
	fmt.Println("directmessagedeliveredack 55555", first)
	if err != nil {
		// Transient Redis failure. Return non-nil so the wrapper
		// emits INTERNAL_SERVER_ERROR; the client's ack retry will
		// race through this path again, and Redis-up resolves
		// cleanly. Returning nil would silently lose the side
		// effects for this message.
		return fmt.Errorf("direct-message-delivered-ack: mark-first: %w", err)
	}
	if !first {
		// Duplicate ack from this user (their own previous device
		// already claimed first). Local echo already fired above;
		// no further work.
		// TODO(observability): increment a "ack_duplicate" counter.
		return nil
	}

	// Step 3 & 4: First-delivery side effects. The Redis marker is
	// already set; if anything below fails the marker remains,
	// which means a client retry would skip these side effects.
	// That's the right outcome — we don't want duplicate broadcasts
	// or duplicate outbox rows from a retry; we accept that this
	// single attempt is the one shot.

	// 3) Broadcast DELIVERED_CONFIRM to the original sender's
	// personal room. Reaches every device the sender has connected
	// (so every UI of the sender renders "✓✓ delivered"). Best-
	// effort: if the sender has zero connected devices the
	// broadcast goes nowhere — the outbox row below is the durable
	// record that drives offline-sync's "tell the sender on
	// reconnect" path.
	confirmPayload := directmessage.DirectMessageDeliveredConfirmEvent{
		ChatID:    payload.ChatID,
		MessageID: payload.MessageID,
		UserID:    receiverUserID,
		DeviceID:  receiverDeviceID,
		Bucket:    payload.Bucket,
		Status:    directmessage.AckTypeDelivered,
	}
	senderRoom := room.UserPersonal(payload.SenderID)
	if err := h.emit.EmitToRooms(ctx, []string{senderRoom}, ackEnvelope{
		Event: event.DirectMessageDeliveredConfirm,
		Data:  confirmPayload,
	}); err != nil {
		// TODO(observability): log broadcast failure.
		fmt.Fprintf(os.Stderr,
			"direct-message-delivered-ack: confirm broadcast failed: sender=%s message=%s err=%v\n",
			payload.SenderID, payload.MessageID, err)
	}

	// 4) Persist outbox row. Best-effort with log + continue
	// semantics — see the package doc for the trade-off rationale.
	// The realtime broadcast above IS the user-visible signal;
	// downstream consumers tolerate occasional row drops in
	// exchange for not erroring out the receiver-side ack flow.
	h.persistAckOutbox(ctx, payload, receiverUserID, receiverDeviceID)

	return nil
}

// persistAckOutbox marshals the ack outbox payload and writes one
// outbox row. Failures are logged and swallowed — see the package
// doc for the explicit trade-off rationale.
//
// AcknowledgedAt is the SERVER-RECEIVE time, captured here at the
// moment of persistence. Downstream analytics (delivery-latency
// computations, SLA dashboards) cannot trust client clocks for this
// value.
//
// AggregateID = payload.MessageID — ack rows are keyed by the
// message they ack so consumers join cleanly against the original
// message's outbox row. Outbox row id is a fresh UUIDv7 (separate
// from the message id) for primary-key uniqueness.
func (h *Handler) persistAckOutbox(
	ctx context.Context,
	payload directmessage.DirectChatDeliveredAckPayload,
	receiverUserID, receiverDeviceID string,
) {
	outboxPayload := directmessage.MessageAckOutboxPayload{
		ChatID:         payload.ChatID,
		MessageID:      payload.MessageID,
		DeviceID:       receiverDeviceID,
		UserID:         receiverUserID,
		Bucket:         payload.Bucket,
		Status:         directmessage.AckTypeDelivered,
		AcknowledgedAt: time.Now().UTC(),
	}
	payloadBytes, err := json.Marshal(outboxPayload)
	if err != nil {
		// TODO(observability): log + metric. Realistically
		// impossible on a well-typed Go struct.
		fmt.Fprintf(os.Stderr,
			"direct-message-delivered-ack: marshal outbox payload: message=%s err=%v\n",
			payload.MessageID, err)
		return
	}

	// Outbox row's OWN id — a fresh UUIDv7, separate from
	// payload.MessageID (which becomes the row's AggregateID below).
	// Keeping them distinct means a retry path that produces a
	// duplicate row keyed on the same message-id collides on
	// AggregateID (downstream consumer dedups) instead of on PK.
	rowID, err := uuid.NewV7()
	if err != nil {
		// TODO(observability): log + metric.
		fmt.Fprintf(os.Stderr,
			"direct-message-delivered-ack: generate outbox row id: message=%s err=%v\n",
			payload.MessageID, err)
		return
	}

	if err := h.outbox.Save(ctx, outbox.Message{
		ID:          rowID,
		AggregateID: payload.MessageID,
		Topic:       directmessage.TopicDirectMessageAcks,
		Payload:     payloadBytes,
	}); err != nil {
		// TODO(observability): log + metric. See trade-off in pkg doc:
		// the Redis marker is set, so retry would skip these side
		// effects; logging records the drop while keeping the
		// realtime broadcast invariant.
		fmt.Fprintf(os.Stderr,
			"direct-message-delivered-ack: persist outbox: message=%s err=%v\n",
			payload.MessageID, err)
	}
}

// ackEnvelope is the wire envelope every emit in this handler
// wraps its payload in. Matches the project's existing
// {event, data} shape — distinct from the success-with-status
// envelopes used elsewhere because this event has no status field
// in its outbound contract.
type ackEnvelope struct {
	Event string `json:"event"`
	Data  any    `json:"data"`
}

// decode pulls the first event argument out of Socket.IO's
// variadic args and unmarshals it into the DTO. Supports JSON objects
// or JSON.stringify (string / []byte). Returns false on any decode
// failure so the caller surfaces a single BAD_REQUEST rather than partial state.
func decode(args []any) (directmessage.DirectChatDeliveredAckPayload, bool) {
	var p directmessage.DirectChatDeliveredAckPayload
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
