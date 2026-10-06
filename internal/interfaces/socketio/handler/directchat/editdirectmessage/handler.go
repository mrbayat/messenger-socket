// Package editdirectmessage contains the Socket.IO event handler
// for EDIT_DIRECT_MESSAGE. The orchestration mirrors
// DIRECT_MESSAGE_SEND (persist → ack → emit):
//
//  1. Decode → BAD_REQUEST on failure.
//
//  2. Validate → BAD_REQUEST on failure (validator's err is
//     observability-only; never reaches the wire).
//
//  3. Session capture (auth middleware guarantees an entry; the
//     defensive !ok branch returns silently because the middleware
//     already emitted ACCESS_DENIED).
//
//  4. Build the ack envelope ({chatId, messageId} from the payload —
//     an edit references the client's existing messageId, no new id).
//
//  5. Block check (UserBlockService.IsBlocked, fail-OPEN on error).
//     Blocked → no receiver rows/emits; the sender's other devices
//     still get the sync and the ack keeps the same shape, so the
//     block stays invisible to the sender.
//
//  6. Persist: ONE DeviceEventStore AppendBatch for every target row
//     (receiver DIRECT_MESSAGE_EDITED + sender-companion
//     EDIT_DIRECT_MESSAGE_SYNC), WITHOUT idempotency keys. Failure →
//     return an error, which the WithErrorRecovery wrapper turns into
//     INTERNAL_SERVER_ERROR. No success ack and no emit; a client
//     retry appends fresh rows.
//
//  7. Ack to the originating socket (EDIT_DIRECT_MESSAGE_RESPONSE) —
//     the edit is durable at this point.
//
//  8. Emit receiver and companion events in parallel, each carrying
//     its store-assigned deviceEventSeq. Best-effort: replay recovers
//     a failed emit.
//
// The ack targets the originating socket via EmitLocal — NOT the
// user's personal room (which would deliver to every device the sender
// has connected). The originating device gets no seq'd event.
//
// AUTHORIZATION beyond block-check: there is none. The handler
// trusts the client-supplied messageId — there's no server-side
// message-ownership store in scope. If product later requires "you
// can only edit messages you sent" enforcement, that's a separate
// scoped change.
//
// Handler-recovery contract: handle() returns nil for every HANDLED
// outcome (success, validation rejection, block). Non-nil — a persist
// or ack failure — is translated by WithErrorRecovery into
// INTERNAL_SERVER_ERROR without exposing the cause to the client.
package editdirectmessage

import (
	"log/slog"

	"context"
	"encoding/json"
	"fmt"
	"github.com/matfagroup/otelkit/logkit"

	"github.com/matfagroup/otelkit/wskit"
	"github.com/zishang520/socket.io/v2/socket"

	"socket-gateway-service/internal/application/routing/dispatcher"
	"socket-gateway-service/internal/application/service/editdirectmessagepersist"
	userblocksvc "socket-gateway-service/internal/application/service/userblock"
	"socket-gateway-service/internal/application/socketsession"
	"socket-gateway-service/internal/domain/chat/directmessage"
	"socket-gateway-service/internal/domain/event"
	domainsocketio "socket-gateway-service/internal/domain/socketio"
	socketiohandler "socket-gateway-service/internal/interfaces/socketio/handler"
)

// Handler implements handler.Registrar for EDIT_DIRECT_MESSAGE.
// Stateless beyond its injected dependencies — structural twin of
// directmessagesend.Handler without a response builder (no new
// UUIDv7 — edits reference the client's existing messageId) and
// without a push notification:
//
//   - validator  — fails fast on malformed payloads
//   - dispatch   — EmitLocal for the ack
//   - userBlocks — block-list lookup (has the receiver blocked the
//     sender?)
//   - persist    — one AppendBatch for all target devices, then the
//     parallel emit with the store-assigned seqs
//   - errors     — SocketErrorResponder for BAD_REQUEST, and via
//     WithErrorRecovery for INTERNAL_SERVER_ERROR
type Handler struct {
	validator  directmessage.EditDirectMessageValidator
	dispatch   dispatcher.Dispatcher
	userBlocks userblocksvc.UserBlockService
	persist    *editdirectmessagepersist.Service
	errors     domainsocketio.SocketErrorResponder
	sessions   socketsession.SocketSessionStore
}

// NewHandler wires the handler from its dependencies.
func NewHandler(
	validator directmessage.EditDirectMessageValidator,
	dispatch dispatcher.Dispatcher,
	userBlocks userblocksvc.UserBlockService,
	persist *editdirectmessagepersist.Service,
	errors domainsocketio.SocketErrorResponder,
	sessions socketsession.SocketSessionStore,
) *Handler {
	return &Handler{
		validator:  validator,
		dispatch:   dispatch,
		userBlocks: userBlocks,
		persist:    persist,
		errors:     errors,
		sessions:   sessions,
	}
}

// Event returns the event-name constant this handler binds to.
func (Handler) Event() string { return event.EditDirectMessage }

// Bind installs the listener on s. The inner handle() method is
// wrapped by WithErrorRecovery so any panic or unexpected non-nil
// return translates into an INTERNAL_SERVER_ERROR emit to the
// originating socket.
func (h *Handler) Bind(s *socket.Socket) {
	socketID := string(s.Id())
	wrapped := socketiohandler.WithErrorRecovery(h.handle, h.errors, h.Event())
	s.On(h.Event(), func(args ...any) {
		if session, ok := h.sessions.Get(socketID); ok && session.UserID != "" {
			_ = wskit.HandleInbound(context.Background(), h.Event(), func(ctx context.Context) error {
				return wrapped(ctx, socketID, args)
			}, wskit.WithConnectionID(socketID), wskit.WithUserID(session.UserID))
			return
		}
		_ = wskit.HandleInbound(context.Background(), h.Event(), func(ctx context.Context) error {
			return wrapped(ctx, socketID, args)
		}, wskit.WithConnectionID(socketID))
	})
}

// handle is the inner handler body. Returns nil for every HANDLED
// outcome (success, validation rejection, block); non-nil only for a
// persist or ack failure (the wrapper translates it into
// INTERNAL_SERVER_ERROR).
func (h *Handler) handle(ctx context.Context, socketID string, args []any) error {
	payload, decodeOK := decode(args)
	if !decodeOK {
		_ = h.errors.EmitBadRequest(ctx, socketID)
		return nil
	}
	if err := h.validator.Validate(payload); err != nil {
		slog.WarnContext(ctx, "bad request: validation failed",
			slog.String("event", h.Event()),
			slog.String("socket_id", socketID),
			slog.Any("error", err),
			logkit.Component("socketio"),
		)
		_ = h.errors.EmitBadRequest(ctx, socketID)
		return nil
	}

	// Identity from the per-socket session store. Auth middleware
	// guarantees an entry; defensive !ok branch returns silently
	// (the middleware already emitted ACCESS_DENIED; we don't
	// double-emit).
	session, ok := h.sessions.Get(socketID)
	if !ok {
		return nil
	}
	senderUserID := session.UserID
	senderDeviceID := session.DeviceID

	// Build the ACK envelope ONCE so both branches emit the same
	// shape (mirrors send's "build before block-check" choice —
	// keeps the envelope deterministic regardless of the block
	// outcome).
	ackEnvelope := directmessage.EditDirectMessageResponseEnvelope{
		Event:  event.EditDirectMessageResponse,
		Status: directmessage.StatusSuccess,
		Data: directmessage.EditDirectMessageResponseData{
			ChatID:    payload.ChatID,
			MessageID: payload.MessageID,
		},
	}

	// Block-validation guard.
	//
	// Direction (read carefully): we are asking "has the RECEIVER
	// (payload.ReceiverUserID, the blocker) added the SENDER
	// (senderUserID, the blocked) to their block list?".
	// UserBlockService.IsBlocked's parameter order is
	// (blockerID, blockedID); the call below honours that.
	//
	// On block-service error: fail-OPEN — treat as not blocked.
	// Block enforcement is a privacy feature, not a security gate;
	// an occasional leak during a real outage is preferable to
	// every legitimate edit during the same outage appearing
	// broken to the user.
	// TODO(observability): log + metric the block-service failure
	// so a chronic outage is detectable.
	blocked, blockErr := h.userBlocks.IsBlocked(ctx, payload.ReceiverUserID, senderUserID)
	if blockErr != nil {
		blocked = false
	}

	// BLOCKED: the receiver must not see the edit, so no receiver rows
	// or emits. The sender's other devices still get the sync, and the
	// ack keeps the same shape so the block is not leaked to the
	// sender.
	// TODO(observability): increment a "blocked_edit_silenced"
	// counter (NEVER visible to the sender).
	persisted, err := h.persist.Persist(ctx, editdirectmessagepersist.Input{
		Delivery:        h.buildDeliveryInput(payload, senderUserID, senderDeviceID),
		SenderSync:      h.buildSenderSyncInput(payload, senderUserID, senderDeviceID),
		ReceiverBlocked: blocked,
	})
	if err != nil {
		return fmt.Errorf("edit-direct-message: persist: %w", err)
	}

	// The events are durable now, so they are emitted even if the ack
	// emit fails; replay would deliver them anyway.
	ackErr := h.dispatch.EmitLocal(ctx, socketID, ackEnvelope)
	h.persist.Emit(ctx, persisted)

	if ackErr != nil {
		return fmt.Errorf("edit-direct-message: emit ack: %w", ackErr)
	}
	return nil
}

// buildDeliveryInput assembles the receiver-side input from the
// validated payload + session-derived sender identity.
// senderDeviceID comes from the authenticated session — never from
// the inbound payload.
func (h *Handler) buildDeliveryInput(
	payload directmessage.EditDirectChatMessagePayload,
	senderUserID, senderDeviceID string,
) directmessage.EditDeliveryDispatchInput {
	return directmessage.EditDeliveryDispatchInput{
		MessageID:      payload.MessageID,
		ChatID:         payload.ChatID,
		ReceiverUserID: payload.ReceiverUserID,
		SenderUserID:   senderUserID,
		SenderDeviceID: senderDeviceID,
		Envelopes:      payload.Envelopes,
	}
}

// buildSenderSyncInput assembles the sender-companion input, used in
// both the blocked and the non-blocked branch. OriginatingDeviceID
// (the session's device) is excluded from the companion rows/emits —
// it already has the edit and receives the ack instead.
func (h *Handler) buildSenderSyncInput(
	payload directmessage.EditDirectChatMessagePayload,
	senderUserID, senderDeviceID string,
) directmessage.EditSenderDeviceSyncInput {
	return directmessage.EditSenderDeviceSyncInput{
		MessageID:           payload.MessageID,
		ChatID:              payload.ChatID,
		ReceiverUserID:      payload.ReceiverUserID,
		SenderUserID:        senderUserID,
		OriginatingDeviceID: senderDeviceID,
		Envelopes:           payload.Envelopes,
	}
}

// decode pulls the first event argument out of Socket.IO's variadic
// args and unmarshals it into the DTO. Supports JSON objects or
// JSON.stringify (string / []byte). Same shape as the send handler's
// decode — kept per-handler rather than extracted because the target
// type differs.
func decode(args []any) (directmessage.EditDirectChatMessagePayload, bool) {
	var p directmessage.EditDirectChatMessagePayload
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
