// Package directmessageseenack contains the Socket.IO event handler
// for DIRECT_MESSAGE_SEEN_ACK. The handler is the receiver-side
// read-receipt endpoint: a receiver's device emits this event when
// the user has actually viewed the message, and the gateway:
//
//  1. Decodes + validates → BAD_REQUEST on failure (no detail leaks).
//  2. Emits a local-ACK echo back to the originating socket
//     UNCONDITIONALLY (even for duplicate acks).
//  3. Atomically marks the (SEEN, chat, message, user) tuple via the
//     SHARED MessageAckTracker — the same atomic SET-NX-EX primitive
//     used by the DELIVERED handler. The AckType parameter namespaces
//     the Redis key so DELIVERED and SEEN markers coexist for the
//     same message without colliding.
//  4. ONLY if first-seen:
//     a) Broadcast DIRECT_MESSAGE_SEEN (NOT _CONFIRM — the
//        cross-platform spec uses the unsuffixed name; do not "fix"
//        the asymmetry with DELIVERED_CONFIRM) to the original
//        sender's personal room. Minimal 2-field payload —
//        chatId + messageId only.
//     b) Persist a row to the SHARED outbox topic
//        TopicDirectMessageAcks with Status = AckTypeSeen.
//        Consumers branch on Status to handle DELIVERED vs SEEN.
//
// Error-mode asymmetry (identical to DELIVERED handler — see its
// package doc for full trade-off discussion):
//
//   - Redis MarkFirst failure → return non-nil → wrapper emits
//     INTERNAL_SERVER_ERROR; client retries.
//   - Broadcast failure → log + continue (best-effort).
//   - Outbox Save failure → log + return nil (best-effort). The
//     Redis marker is ALREADY set; returning error would force a
//     retry that would skip the side effects entirely, losing the
//     outbox row forever.
//
// REUSE STATEMENT: this handler shares MessageAckTracker,
// MessageAckOutboxPayload, MessageAckMarker (via the tracker), and
// TopicDirectMessageAcks with the DELIVERED handler. The two
// handlers are intentional twins; extracting a base type would
// over-abstract for only two ack types. If a third ack type lands,
// revisit.
package directmessageseenack

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"time"

	"github.com/google/uuid"
	"github.com/zishang520/socket.io/v2/socket"

	"github.com/matfa/api-gateway-websocket/internal/application/port"
	"github.com/matfa/api-gateway-websocket/internal/domain/chat/directmessage"
	"github.com/matfa/api-gateway-websocket/internal/domain/chat/room"
	"github.com/matfa/api-gateway-websocket/internal/domain/event"
	"github.com/matfa/api-gateway-websocket/internal/domain/outbox"
	domainsocketio "github.com/matfa/api-gateway-websocket/internal/domain/socketio"
	socketiohandler "github.com/matfa/api-gateway-websocket/internal/interfaces/socketio/handler"
)

// placeholderReceiverUserID / placeholderReceiverDeviceID are the
// hardcoded receiver identity pending the auth-session integration.
// Same values and TODO style as the DELIVERED handler — one grep on
// "placeholderReceiver" finds every site to update when auth lands.
//
// TODO(auth): replace both with values from the authenticated socket
// session. The Redis idempotency key derivation is unchanged; only
// the value source changes.
const (
	placeholderReceiverUserID   = "test-user"
	placeholderReceiverDeviceID = "test-device"
)

// Handler implements handler.Registrar for DIRECT_MESSAGE_SEEN_ACK.
// Dependency list intentionally identical to
// DirectMessageDeliveredAckHandler — the shared MessageAckTracker /
// OutboxRepository / SocketErrorResponder are wired ONCE in DI and
// injected into both handlers.
type Handler struct {
	validator directmessage.DirectMessageSeenAckValidator
	emit      port.Emitter
	tracker   directmessage.MessageAckTracker
	outbox    port.OutboxRepository
	errors    domainsocketio.SocketErrorResponder
}

// NewHandler wires the handler from its dependencies.
func NewHandler(
	validator directmessage.DirectMessageSeenAckValidator,
	emit port.Emitter,
	tracker directmessage.MessageAckTracker,
	outboxRepo port.OutboxRepository,
	errors domainsocketio.SocketErrorResponder,
) *Handler {
	return &Handler{
		validator: validator,
		emit:      emit,
		tracker:   tracker,
		outbox:    outboxRepo,
		errors:    errors,
	}
}

// Event returns the event-name constant this handler binds to.
func (Handler) Event() string { return event.DirectMessageSeenAck }

// Bind installs the listener on s, wrapped by WithErrorRecovery so
// panics / unexpected non-nil returns surface as INTERNAL_SERVER_ERROR
// to the originating socket.
func (h *Handler) Bind(s *socket.Socket) {
	socketID := string(s.Id())
	wrapped := socketiohandler.WithErrorRecovery(h.handle, h.errors, h.Event())
	s.On(h.Event(), func(args ...any) {
		_ = wrapped(context.Background(), socketID, args)
	})
}

// handle is the inner handler body. Returns nil for every HANDLED
// outcome (success, validation rejection, duplicate ack); reserves
// non-nil for Redis MarkFirst failure (the only path that triggers
// INTERNAL_SERVER_ERROR — broadcast and outbox failures are
// log-and-continue per the trade-off discussion in the package doc).
func (h *Handler) handle(ctx context.Context, socketID string, args []any) error {
	payload, decodeOK := decode(args)
	if !decodeOK {
		// TODO(observability): log decode failure server-side.
		_ = h.errors.EmitBadRequest(ctx, socketID)
		return nil
	}

	if err := h.validator.Validate(payload); err != nil {
		// Validator's err carries per-field detail for server-side
		// diagnostics; NEVER forwarded to the wire. Client sees the
		// categorical BAD_REQUEST (data: {}).
		// TODO(observability): log err with event + socket id.
		_ = err
		_ = h.errors.EmitBadRequest(ctx, socketID)
		return nil
	}

	// Receiver identity. Hardcoded pending auth — see TODO(auth) on
	// the package-level constants. Same values as the DELIVERED
	// handler so the post-auth migration touches both with one grep.
	receiverUserID := placeholderReceiverUserID
	receiverDeviceID := placeholderReceiverDeviceID

	// Step 1: Local ACK echo to the originating socket. Fires
	// UNCONDITIONALLY — every ack gets a server response so the
	// client's retry logic doesn't have to distinguish "silently
	// dropped" from "already seen." Best-effort: emit failure here
	// does not abort the flow (the idempotency check still needs
	// to run for correct accounting).
	echo := directmessage.DirectMessageSeenAckEcho{
		ChatID:    payload.ChatID,
		MessageID: payload.MessageID,
	}
	if err := h.emit.EmitToSocket(ctx, socketID, ackEnvelope{
		Event: event.DirectMessageSeenAck,
		Data:  echo,
	}); err != nil {
		// TODO(observability): log emit failure with messageId.
		fmt.Fprintf(os.Stderr,
			"direct-message-seen-ack: echo emit failed: socket=%s message=%s err=%v\n",
			socketID, payload.MessageID, err)
	}

	// Step 2: Atomic first-seen check + claim. Reuses the same
	// MessageAckTracker as DELIVERED — only the AckType differs.
	// The Redis key namespaces by AckType, so DELIVERED and SEEN
	// markers for the same message coexist independently. A user
	// can have both markers set (the normal case once they view the
	// message) without one erasing the other.
	first, err := h.tracker.MarkFirst(
		ctx,
		directmessage.AckTypeSeen,
		payload.ChatID,
		payload.MessageID,
		receiverUserID,
	)
	if err != nil {
		// Transient Redis failure. Surface as INTERNAL_SERVER_ERROR
		// via the wrapper; client's ack retry races through this
		// path again, and Redis-up resolves cleanly.
		return fmt.Errorf("direct-message-seen-ack: mark-first: %w", err)
	}
	if !first {
		// Duplicate SEEN ack from this user (their previous device
		// already claimed first). Local echo above already fired;
		// no further work.
		// TODO(observability): increment a "seen_ack_duplicate" counter.
		return nil
	}

	// Step 3: Broadcast DIRECT_MESSAGE_SEEN to the original sender's
	// personal room. Reaches every device the sender has connected
	// so each UI flips "delivered" to "seen" for the message.
	// Minimal payload: chatId + messageId only — the sender's UI
	// already knows everything else; the broadcast just trips one
	// icon transition.
	//
	// Best-effort. If the sender has zero connected devices the
	// broadcast goes nowhere — the outbox row below is the durable
	// record that drives offline-sync "tell the sender on
	// reconnect."
	seenPayload := directmessage.DirectMessageSeenEvent{
		ChatID:    payload.ChatID,
		MessageID: payload.MessageID,
	}
	senderRoom := room.UserPersonal(payload.SenderID)
	if err := h.emit.EmitToRooms(ctx, []string{senderRoom}, ackEnvelope{
		Event: event.DirectMessageSeen,
		Data:  seenPayload,
	}); err != nil {
		// TODO(observability): log broadcast failure.
		fmt.Fprintf(os.Stderr,
			"direct-message-seen-ack: seen broadcast failed: sender=%s message=%s err=%v\n",
			payload.SenderID, payload.MessageID, err)
	}

	// Step 4: Persist outbox row. Reuses MessageAckOutboxPayload
	// from the DELIVERED phase — same struct, same topic; only the
	// Status field's value differs (AckTypeSeen here vs
	// AckTypeDelivered there). Downstream consumers branch on
	// Status to fan into per-event-type pipelines.
	h.persistAckOutbox(ctx, payload, receiverUserID, receiverDeviceID)

	return nil
}

// persistAckOutbox marshals the ack outbox payload and writes one
// outbox row. Failures are logged and swallowed — see the package
// doc (and the DELIVERED handler's package doc) for the explicit
// trade-off rationale.
//
// AcknowledgedAt is the SERVER-RECEIVE time, captured here at the
// moment of persistence. Downstream analytics (read-latency dashboards,
// SLA metrics) cannot trust client clocks for this value.
//
// AggregateID = payload.MessageID — ack rows are keyed by the message
// they ack so consumers join cleanly against the original message's
// outbox row. Outbox row id is a fresh UUIDv7 (separate from the
// message id) for primary-key uniqueness.
func (h *Handler) persistAckOutbox(
	ctx context.Context,
	payload directmessage.DirectChatSeenAckPayload,
	receiverUserID, receiverDeviceID string,
) {
	outboxPayload := directmessage.MessageAckOutboxPayload{
		ChatID:         payload.ChatID,
		MessageID:      payload.MessageID,
		DeviceID:       receiverDeviceID,
		UserID:         receiverUserID,
		Bucket:         payload.Bucket,
		Status:         directmessage.AckTypeSeen,
		AcknowledgedAt: time.Now().UTC(),
	}
	payloadBytes, err := json.Marshal(outboxPayload)
	if err != nil {
		// TODO(observability): log + metric. Realistically impossible
		// on a well-typed Go struct.
		fmt.Fprintf(os.Stderr,
			"direct-message-seen-ack: marshal outbox payload: message=%s err=%v\n",
			payload.MessageID, err)
		return
	}

	rowID, err := uuid.NewV7()
	if err != nil {
		// TODO(observability): log + metric.
		fmt.Fprintf(os.Stderr,
			"direct-message-seen-ack: generate outbox row id: message=%s err=%v\n",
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
			"direct-message-seen-ack: persist outbox: message=%s err=%v\n",
			payload.MessageID, err)
	}
}

// ackEnvelope is the wire envelope every emit in this handler wraps
// its payload in. Same shape as the DELIVERED handler's envelope —
// {event, data} pinning the event name at the JSON level alongside
// the Socket.IO event name on the channel.
type ackEnvelope struct {
	Event string `json:"event"`
	Data  any    `json:"data"`
}

// decode pulls the first event argument out of Socket.IO's variadic
// args and unmarshals it into the DTO. Same round-trip-through-json
// pattern as every other handler in this codebase.
func decode(args []any) (directmessage.DirectChatSeenAckPayload, bool) {
	var p directmessage.DirectChatSeenAckPayload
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
