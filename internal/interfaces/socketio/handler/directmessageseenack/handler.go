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
//  4. ONLY if first-seen: broadcast DIRECT_MESSAGE_SEEN (NOT
//     _CONFIRM — the cross-platform spec uses the unsuffixed name;
//     do not "fix" the asymmetry with DELIVERED_CONFIRM) to the
//     original sender's personal room. Minimal 2-field payload —
//     chatId + messageId only.
//
// Error-mode asymmetry (identical to DELIVERED handler — see its
// package doc):
//
//   - Redis MarkFirst failure → return non-nil → wrapper emits
//     INTERNAL_SERVER_ERROR; client retries.
//   - Broadcast failure → log + continue (best-effort).
//
// PERSISTENCE: there is none on this path. The Redis first-seen
// marker via MessageAckTracker handles idempotency for repeated
// acks; no durable record of ack events is kept.
//
// REUSE STATEMENT: this handler shares MessageAckTracker and
// MessageAckMarker (via the tracker) with the DELIVERED handler.
// The two handlers are intentional twins; extracting a base type
// would over-abstract for only two ack types.
package directmessageseenack

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/zishang520/socket.io/v2/socket"

	"socket-gateway-service/internal/application/port"
	"socket-gateway-service/internal/application/socketsession"
	"socket-gateway-service/internal/domain/chat/directmessage"
	"socket-gateway-service/internal/domain/event"
	domainsocketio "socket-gateway-service/internal/domain/socketio"
	socketiohandler "socket-gateway-service/internal/interfaces/socketio/handler"
	"socket-gateway-service/pkg/logger"
)

// Handler implements handler.Registrar for DIRECT_MESSAGE_SEEN_ACK.
// Dependency list intentionally identical to
// DirectMessageDeliveredAckHandler — the shared MessageAckTracker /
// SocketErrorResponder are wired ONCE in DI and injected into both
// handlers.
type Handler struct {
	validator   directmessage.DirectMessageSeenAckValidator
	emit        port.Emitter
	tracker     directmessage.MessageAckTracker
	seenFanout  directmessage.DirectMessageSeenDispatcher
	errors      domainsocketio.SocketErrorResponder
	sessions    socketsession.SocketSessionStore
}

// NewHandler wires the handler from its dependencies.
//
// seenFanout is the substrate-backed fanout for the first-seen
// broadcast to the SENDER's devices. Replaces the legacy direct
// room.UserPersonal(senderID) emit — per-device delivery via
// EventDispatcher (allocate device_seq → Kafka persist → UserDevice
// room emit), wire payload preserved exactly except for the added
// deviceEventSeq field.
func NewHandler(
	validator directmessage.DirectMessageSeenAckValidator,
	emit port.Emitter,
	tracker directmessage.MessageAckTracker,
	seenFanout directmessage.DirectMessageSeenDispatcher,
	errors domainsocketio.SocketErrorResponder,
	sessions socketsession.SocketSessionStore,
) *Handler {
	return &Handler{
		validator:  validator,
		emit:       emit,
		tracker:    tracker,
		seenFanout: seenFanout,
		errors:     errors,
		sessions:   sessions,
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
// INTERNAL_SERVER_ERROR — broadcast failures are log-and-continue).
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

	// Receiver identity from the per-socket session store
	// (populated by IDENTIFY, validated per-event by the auth
	// middleware). Defensive !ok branch covers the
	// disconnect-cleanup race; treat as silent no-op.
	session, ok := h.sessions.Get(socketID)
	if !ok {
		return nil
	}
	receiverUserID := session.UserID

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
		logger.Warn("direct-message-seen-ack: echo emit failed",
			"socket_id", socketID,
			"message_id", payload.MessageID,
			"err", err,
		)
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

	// Step 3: Fan DIRECT_MESSAGE_SEEN out to the original sender's
	// devices via the device-event substrate. The Redis MarkFirst
	// above is the idempotency gate; if the fanout below silently
	// no-ops (sender offline / device-resolution failure / per-device
	// dispatch failure), the marker remains set and a client retry
	// would skip this step — the right outcome: no duplicate
	// broadcasts from a retry; this single attempt is the one shot.
	//
	// MIGRATED — per-device dispatch via the substrate (replaces
	// the legacy direct UserPersonal broadcast):
	//
	//   - device resolution via userdevicequery.GetOtherUserDeviceIDs
	//     inside the dispatcher (filters the receiver's deviceId in
	//     the self-message edge case; no-op when sender != receiver)
	//   - per-device device_seq allocated by EventDispatcher (one
	//     Redis-pipeline INCR for N devices)
	//   - Kafka publish to device-event-store BEFORE the socket emit
	//     (persistence is the source of truth for offline replay)
	//   - per-device emit to deviceevent.DeviceRoom(deviceID)
	//   - Wire data preserves the two legacy fields (chatId,
	//     messageId); adds deviceEventSeq
	//
	// Best-effort: seenFanout.Dispatch never returns a non-nil error
	// (the substrate is fire-and-forget per its contract); the
	// dispatcher logs every failure mode itself. We swallow the
	// returned nil-or-error defensively + continue.
	dispatchErr := h.seenFanout.Dispatch(ctx, directmessage.SeenDispatchInput{
		SenderID:         payload.SenderID,
		ReceiverDeviceID: session.DeviceID,
		ChatID:           payload.ChatID,
		MessageID:        payload.MessageID,
	})
	if dispatchErr != nil {
		// Defensive: the dispatcher contract says nil-only. If a
		// future implementation diverges, log + continue rather than
		// breaking the ACK handler flow.
		logger.Error("direct-message-seen-ack: seen fanout returned error (best-effort; ack flow continues)",
			"category", "DISPATCH",
			"subCategory", "SEEN",
			"sender_id", payload.SenderID,
			"message_id", payload.MessageID,
			"err", dispatchErr,
		)
	}

	return nil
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
// args and unmarshals it into the DTO. Supports JSON objects or
// JSON.stringify (string / []byte).
func decode(args []any) (directmessage.DirectChatSeenAckPayload, bool) {
	var p directmessage.DirectChatSeenAckPayload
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
