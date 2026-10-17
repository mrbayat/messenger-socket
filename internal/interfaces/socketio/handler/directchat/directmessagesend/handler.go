// Package directmessagesend contains the Socket.IO event handler
// for DIRECT_MESSAGE_SEND. The orchestration is:
//
//  1. Decode → BAD_REQUEST on failure.
//
//  2. Validate → BAD_REQUEST on failure (validation err is
//     observability-only; never reaches the wire).
//
//  3. Build the ack envelope (canSeen=true) with the server messageId
//     and timestamp fixed per (sender, clientMessageId) by
//     directmessageid, so a resend reuses both.
//
//  4. Block check (UserBlockService.IsBlocked, fail-OPEN on error),
//     skipped for self chats (receiverUserId == sender) like
//     chatjoin. Blocked → canSeen=false and no receiver rows/emits.
//
//  5. Persist: ONE DeviceEventStore AppendBatch for every target row
//     (receiver DIRECT_MESSAGE_DELIVERED + sender-companion
//     DIRECT_MESSAGE_SYNC). Failure → return an error, which the
//     WithErrorRecovery wrapper turns into INTERNAL_SERVER_ERROR. No
//     success ack and no emit; the client resends with the same
//     messageId and the idempotency keys keep the store free of
//     duplicate rows.
//
//  6. Ack to the originating socket (DIRECT_MESSAGE_SEND_RESPONSE) —
//     the message is durable at this point.
//
//  7. Emit receiver and companion events in parallel, each carrying
//     its store-assigned deviceEventSeq. Best-effort: replay recovers
//     a failed emit.
//
//  8. Non-blocked only: chat-message-new to message-state-service
//     (synchronous, bounded, best-effort; raises the receiver's
//     unread count — skipped for self chats), push notification
//     (async) + MessageSent metric.
//
// The ack targets the originating socket via EmitLocal — NOT the
// user's personal room (which would deliver to every device the sender
// has connected). The originating device gets no seq'd event.
//
// Handler-recovery contract: handle() returns nil for every HANDLED
// outcome (success, validation rejection, block). Non-nil — a persist
// or ack failure — is translated by WithErrorRecovery into
// INTERNAL_SERVER_ERROR without exposing the cause to the client.
package directmessagesend

import (
	"log/slog"

	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/matfagroup/otelkit/logkit"

	"github.com/matfagroup/otelkit/metrickit"
	"github.com/matfagroup/otelkit/wskit"
	"github.com/zishang520/socket.io/v2/socket"

	"socket-gateway-service/internal/application/port"
	"socket-gateway-service/internal/application/routing/dispatcher"
	"socket-gateway-service/internal/application/service/directmessageid"
	"socket-gateway-service/internal/application/service/directmessagesendpersist"
	userblocksvc "socket-gateway-service/internal/application/service/userblock"
	"socket-gateway-service/internal/application/socketsession"
	"socket-gateway-service/internal/domain/chat/directmessage"
	"socket-gateway-service/internal/domain/event"
	"socket-gateway-service/internal/domain/messagestate"
	domainsocketio "socket-gateway-service/internal/domain/socketio"
	socketiohandler "socket-gateway-service/internal/interfaces/socketio/handler"
)

// Handler implements handler.Registrar for DIRECT_MESSAGE_SEND.
// Stateless beyond its injected dependencies:
//
//   - validator    — fails fast on malformed payloads
//   - builder      — assembles the ack envelope around the server
//     messageId from ids
//   - ids          — the server messageId and timestamp, fixed per
//     (sender, clientMessageId) and reused in the ack and in every
//     persisted/emitted payload
//   - dispatch     — EmitLocal for the ack
//   - userBlocks   — block-list lookup (has the receiver blocked the
//     sender?), skipped when receiverUserId == sender (self chat)
//   - persist      — one AppendBatch for all target devices, then the
//     parallel emit with the store-assigned seqs
//   - notification — async chat:direct:new push for the receiver
//   - chatState    — chat-message-new for the receiver's unread count
//   - errors       — SocketErrorResponder for BAD_REQUEST, and via
//     WithErrorRecovery for INTERNAL_SERVER_ERROR
type Handler struct {
	validator    directmessage.DirectMessageSendValidator
	builder      directmessage.DirectMessageSendResponseBuilder
	ids          directmessageid.Assigner
	dispatch     dispatcher.Dispatcher
	userBlocks   userblocksvc.UserBlockService
	persist      *directmessagesendpersist.Service
	notification directmessage.MessageNotificationProcessor
	chatState    port.ChatStatePublisher
	errors       domainsocketio.SocketErrorResponder
	sessions     socketsession.SocketSessionStore
}

// NewHandler wires the handler from its dependencies.
func NewHandler(
	validator directmessage.DirectMessageSendValidator,
	builder directmessage.DirectMessageSendResponseBuilder,
	ids directmessageid.Assigner,
	dispatch dispatcher.Dispatcher,
	userBlocks userblocksvc.UserBlockService,
	persist *directmessagesendpersist.Service,
	notification directmessage.MessageNotificationProcessor,
	chatState port.ChatStatePublisher,
	errors domainsocketio.SocketErrorResponder,
	sessions socketsession.SocketSessionStore,
) *Handler {
	return &Handler{
		validator:    validator,
		builder:      builder,
		ids:          ids,
		dispatch:     dispatch,
		userBlocks:   userBlocks,
		persist:      persist,
		notification: notification,
		chatState:    chatState,
		errors:       errors,
		sessions:     sessions,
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
		sess, _ := h.sessions.Get(socketID)
		_ = wskit.HandleInbound(context.Background(), h.Event(), func(ctx context.Context) error {
			return wrapped(ctx, socketID, args)
		}, wskit.WithConnectionID(socketID), wskit.WithUserID(sess.UserID))
	})
}

// handle is the inner handler body. Returns nil for every HANDLED
// outcome (success, validation rejection, block); non-nil only for a
// persist or ack failure (the wrapper translates it into
// INTERNAL_SERVER_ERROR).
func (h *Handler) handle(ctx context.Context, socketID string, args []any) error {
	handleStart := time.Now()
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

	// Identity from the per-socket session store. Needed before
	// Validate so self-chat envelope rules can compare sender to
	// receiverUserId. Auth middleware guarantees an entry by the
	// time this runs; defensive !ok branch returns nil silently
	// (the middleware already emitted ACCESS_DENIED; we don't
	// double-emit).
	session, ok := h.sessions.Get(socketID)
	if !ok {
		return nil
	}
	senderUserID := session.UserID
	senderDeviceID := session.DeviceID
	senderDisplayName := session.DisplayName

	if err := h.validator.Validate(payload, senderUserID); err != nil {
		slog.WarnContext(ctx, "bad request: validation failed",
			slog.String("event", h.Event()),
			slog.String("socket_id", socketID),
			slog.Any("error", err),
			logkit.Component("socketio"),
		)
		_ = h.errors.EmitBadRequest(ctx, socketID)
		return nil
	}

	// The server messageId is fixed per (sender, clientMessageId) and
	// reused in the ack and in every persisted/emitted payload, so a
	// resend matches the rows the first send stored.
	idStart := time.Now()
	assigned := h.ids.Assign(ctx, senderUserID, payload.MessageID)
	idDur := time.Since(idStart)
	envelope := h.builder.Build(payload, assigned.MessageID)

	// Server-authoritative send timestamp (Unix ms), shared by every
	// persisted/emitted payload and fixed with the messageId. The
	// client's payload.Timestamp is IGNORED for output — clocks are
	// untrusted (skew, tampering).
	serverTimestamp := assigned.TimestampMs

	// Block-validation guard (skipped for self chats — see
	// receiverBlocked). BLOCKED: the receiver must not see the
	// message, so no receiver rows or emits. The sender's other
	// devices still get it, and the ack keeps canSeen=false so the
	// sender's client neither times out nor waits for a seen receipt.
	// TODO(observability): increment a "blocked_send_silenced"
	// counter (NEVER visible to the sender).
	blockStart := time.Now()
	blocked := h.receiverBlocked(ctx, payload.ReceiverUserID, senderUserID)
	blockDur := time.Since(blockStart)
	if blocked {
		envelope.Data.CanSeen = false
	}

	persistStart := time.Now()
	persisted, err := h.persist.Persist(ctx, directmessagesendpersist.Input{
		ClientMessageID: payload.MessageID,
		Delivery:        h.buildDeliveryInput(envelope, payload, senderUserID, senderDeviceID, senderDisplayName, serverTimestamp),
		SenderSync:      h.buildSenderSyncInput(envelope, payload, senderUserID, senderDeviceID, serverTimestamp),
		ReceiverBlocked: blocked,
	})
	persistDur := time.Since(persistStart)
	if err != nil {
		slog.WarnContext(ctx, "direct-message-send: timing (persist failed)",
			slog.String("message_id", envelope.Data.MessageID),
			slog.String("client_message_id", payload.MessageID),
			slog.Bool("id_reused", assigned.Reused),
			slog.Float64("id_assign_ms", durationMs(idDur)),
			slog.Float64("block_check_ms", durationMs(blockDur)),
			slog.Float64("persist_ms", durationMs(persistDur)),
			slog.Float64("total_ms", durationMs(time.Since(handleStart))),
			slog.Any("error", err),
			logkit.Component("socketio"),
		)
		return fmt.Errorf("direct-message-send: persist: %w", err)
	}

	// The events are durable now, so they are emitted even if the ack
	// emit fails; replay would deliver them anyway.
	ackStart := time.Now()
	ackErr := h.dispatch.EmitLocal(ctx, socketID, envelope)
	ackDur := time.Since(ackStart)

	emitStart := time.Now()
	h.persist.Emit(ctx, persisted)
	emitDur := time.Since(emitStart)

	slog.InfoContext(ctx, "direct-message-send: timing",
		slog.String("message_id", envelope.Data.MessageID),
		slog.String("client_message_id", payload.MessageID),
		slog.Bool("blocked", blocked),
		slog.Bool("id_reused", assigned.Reused),
		slog.Int("envelopes", len(payload.Envelopes)),
		slog.Float64("prepare_ms", durationMs(blockStart.Sub(handleStart))),
		slog.Float64("id_assign_ms", durationMs(idDur)),
		slog.Float64("block_check_ms", durationMs(blockDur)),
		slog.Float64("persist_ms", durationMs(persistDur)),
		slog.Float64("ack_ms", durationMs(ackDur)),
		slog.Float64("emit_ms", durationMs(emitDur)),
		slog.Float64("total_ms", durationMs(time.Since(handleStart))),
		logkit.Component("socketio"),
	)

	if !blocked {
		// Self chats have no peer unread to raise.
		if !isSelfChat(senderUserID, payload.ReceiverUserID) {
			h.publishMessageNew(ctx, payload, envelope.Data.MessageID)
		}

		// Async chat:direct:new push, gated on the receiver being
		// offline and not having push notifications turned off;
		// failures are logged inside the processor and never affect
		// the send.
		h.notification.Process(ctx, payload.ChatID, payload.ReceiverUserID, senderUserID, envelope.Data.MessageID, string(payload.MessageType))
		metrickit.MessageSent(ctx, string(payload.MessageType), "direct")
	}

	if ackErr != nil {
		return fmt.Errorf("direct-message-send: emit ack: %w", ackErr)
	}
	return nil
}

// messageNewTimeout bounds the unread publish. The ack is already out,
// so this only holds the socket's chat lane; a broker outage must not
// hold it for the producer's full retry budget.
const messageNewTimeout = 2 * time.Second

// publishMessageNew raises the receiver's unread count. It runs inline,
// not on the AsyncRunner: the runner drops tasks silently when its
// queue is full, which would under-count unread with no trace. A
// resend publishes again under the same messageId; the server's
// watermark keeps it from counting twice.
func (h *Handler) publishMessageNew(ctx context.Context, payload directmessage.DirectChatMessagePayload, messageID string) {
	ctx, cancel := context.WithTimeout(ctx, messageNewTimeout)
	defer cancel()
	if err := h.chatState.PublishMessageNew(ctx, messagestate.MessageNew{
		ReceiverID: payload.ReceiverUserID,
		ChatID:     payload.ChatID,
		MsgID:      messageID,
	}); err != nil {
		slog.WarnContext(ctx, "direct-message-send: chat-message-new publish failed (best-effort; send already acked)",
			slog.String("receiver_id", payload.ReceiverUserID),
			slog.String("chat_id", payload.ChatID),
			slog.String("message_id", messageID),
			slog.Any("err", err),
			logkit.Component("socketio"),
		)
	}
}

// buildDeliveryInput assembles the receiver-side input from the
// validated payload + server-generated envelope. MessageID is reused
// from envelope.Data.MessageID so receiver and sender correlate by one
// id.
//
// senderDeviceID is the authenticated session's DeviceID — never from
// the inbound payload (clients cannot supply this). serverTimestamp
// replaces the client's payload.Timestamp on the wire.
func (h *Handler) buildDeliveryInput(
	envelope directmessage.DirectMessageSendResponseEnvelope,
	payload directmessage.DirectChatMessagePayload,
	senderUserID, senderDeviceID, senderDisplayName string,
	serverTimestamp int64,
) directmessage.DeliveryDispatchInput {
	return directmessage.DeliveryDispatchInput{
		MessageID:        envelope.Data.MessageID,
		MessageType:      payload.MessageType,
		ReplyToMessageID: payload.ReplyToMessageID,
		IsForward:        payload.IsForward,
		ChatID:           payload.ChatID,
		Timestamp:        serverTimestamp,
		ReceiverUserID:   payload.ReceiverUserID,
		SenderUserID:     senderUserID,
		DisplayName:      senderDisplayName,
		SenderDeviceID:   senderDeviceID,
		Envelopes:        payload.Envelopes,
	}
}

// buildSenderSyncInput assembles the sender-companion input.
// OriginatingDeviceID (the session's device) is excluded from the
// companion rows/emits — it receives the ack instead. CanSeen mirrors
// the ack's canSeen.
func (h *Handler) buildSenderSyncInput(
	envelope directmessage.DirectMessageSendResponseEnvelope,
	payload directmessage.DirectChatMessagePayload,
	senderUserID, senderDeviceID string,
	serverTimestamp int64,
) directmessage.SenderDeviceSyncInput {
	return directmessage.SenderDeviceSyncInput{
		MessageID:           envelope.Data.MessageID,
		MessageType:         payload.MessageType,
		ReplyToMessageID:    payload.ReplyToMessageID,
		IsForward:           payload.IsForward,
		ChatID:              payload.ChatID,
		Timestamp:           serverTimestamp,
		ReceiverUserID:      payload.ReceiverUserID,
		SenderUserID:        senderUserID,
		OriginatingDeviceID: senderDeviceID,
		CanSeen:             envelope.Data.CanSeen,
		Envelopes:           payload.Envelopes,
	}
}

// isSelfChat reports whether the sender is messaging themselves.
func isSelfChat(senderUserID, receiverUserID string) bool {
	return senderUserID == receiverUserID
}

// receiverBlocked reports whether the receiver has blocked the sender.
// Self chats skip the lookup (same idea as chatjoin skipping privacy
// checks when the requester joined their own chat). On block-service
// error: fail-OPEN — treat as not blocked. Block enforcement is a
// privacy feature, not a security gate; an occasional leak during a
// real outage is preferable to every legitimate send during the same
// outage appearing broken to the user.
//
// Direction: IsBlocked(blockerID, blockedID) — has the RECEIVER
// blocked the SENDER?
// TODO(observability): log + metric the block-service failure so a
// chronic outage is detectable.
func (h *Handler) receiverBlocked(ctx context.Context, receiverUserID, senderUserID string) bool {
	if isSelfChat(senderUserID, receiverUserID) {
		return false
	}
	blocked, err := h.userBlocks.IsBlocked(ctx, receiverUserID, senderUserID)
	if err != nil {
		return false
	}
	return blocked
}

// durationMs renders d as fractional milliseconds so sub-ms steps stay
// visible in the timing logs.
func durationMs(d time.Duration) float64 {
	return float64(d.Microseconds()) / 1000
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
