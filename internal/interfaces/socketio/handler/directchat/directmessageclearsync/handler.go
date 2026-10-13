// Package directmessageclearsync contains the Socket.IO event
// handler for DIRECT_MESSAGE_CLEAR_SYNC. The handler is the
// originating-device endpoint for cross-device clear-chat
// synchronisation:
//
//  1. Decodes { chatId } → BAD_REQUEST on failure.
//
//  2. Validates → BAD_REQUEST on failure (no detail leaks; the
//     validator's error is observability-only). chatId is required.
//
//  3. Captures the authenticated session (UserID + DeviceID). The
//     registry-wide auth middleware guarantees the session is
//     present; the defensive !ok branch covers the disconnect-
//     cleanup race.
//
//  4. DeleteChatState(session user, chatId) on message-state-service.
//     Failure → INTERNAL_SERVER_ERROR: no ack, no persist, no emit.
//     An already-deleted chat is success, so a client retry is safe.
//
//  5. GetOtherUserDeviceIDs(session user, session device). Failure →
//     INTERNAL_SERVER_ERROR. No other device → skips steps 6 and 8
//     (no AppendBatch, no emit, so no deviceEventSeq) and only ACKs
//     with {}.
//
//  6. Persist: ONE DeviceEventStore AppendBatch with one
//     DIRECT_MESSAGE_CLEARED row ({chatId, clearedAt}) per other
//     device (user_id = session user), all sharing one clearedAt. No
//     idempotency keys. Failure → return an error, which the
//     WithErrorRecovery wrapper turns into INTERNAL_SERVER_ERROR: no
//     success ack and no emit; a client retry appends fresh rows.
//
//  7. ACKs the originating socket with an EMPTY payload ({}) — the
//     events are durable at this point.
//
//  8. Emits every event ({chatId}) with its store-assigned
//     deviceEventSeq under the wire event DIRECT_MESSAGE_CLEAR_SYNC.
//     Best-effort: replay recovers a failed emit.
//
// Only the user's OWN devices are targets; the chat partner is not.
//
// Handler-recovery contract: handle() returns nil for every HANDLED
// outcome (success, validation rejection). Non-nil — a chat-state
// delete, device lookup, persist or ack failure — is translated by
// WithErrorRecovery into INTERNAL_SERVER_ERROR without exposing the
// cause to the client.
package directmessageclearsync

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"

	"github.com/matfagroup/otelkit/logkit"
	"github.com/matfagroup/otelkit/wskit"
	"github.com/zishang520/socket.io/v2/socket"

	"socket-gateway-service/internal/application/port"
	"socket-gateway-service/internal/application/response"
	"socket-gateway-service/internal/application/routing/dispatcher"
	"socket-gateway-service/internal/application/service/directmessageclearpersist"
	"socket-gateway-service/internal/application/service/userdevicequery"
	"socket-gateway-service/internal/application/socketsession"
	"socket-gateway-service/internal/domain/chat/directmessage"
	"socket-gateway-service/internal/domain/event"
	domainsocketio "socket-gateway-service/internal/domain/socketio"
	socketiohandler "socket-gateway-service/internal/interfaces/socketio/handler"
)

// Handler implements handler.Registrar for
// DIRECT_MESSAGE_CLEAR_SYNC. Stateless beyond its injected
// dependencies:
//
//   - validator  — structural validation of the inbound DTO.
//   - chatStates — DeleteChatState on message-state-service.
//   - devices    — the user's other devices (GetOtherUserDeviceIDs).
//   - persist    — one AppendBatch for all companion devices, then the
//     emit with the store-assigned seqs.
//   - dispatch   — EmitLocal for the ACK back to the originating
//     socket.
//   - errors     — centralised SocketErrorResponder for the
//     BAD_REQUEST path (and indirectly, via the
//     WithErrorRecovery wrapper, for INTERNAL_SERVER_ERROR).
//   - sessions   — per-socket session store; provides the
//     authenticated UserID + DeviceID.
type Handler struct {
	validator  directmessage.DirectMessageClearSyncValidator
	chatStates port.ChatStateClient
	devices    userdevicequery.UserDeviceQueryService
	persist    *directmessageclearpersist.Service
	dispatch   dispatcher.Dispatcher
	errors     domainsocketio.SocketErrorResponder
	sessions   socketsession.SocketSessionStore
}

// NewHandler wires the handler from its dependencies.
func NewHandler(
	validator directmessage.DirectMessageClearSyncValidator,
	chatStates port.ChatStateClient,
	devices userdevicequery.UserDeviceQueryService,
	persist *directmessageclearpersist.Service,
	dispatch dispatcher.Dispatcher,
	errors domainsocketio.SocketErrorResponder,
	sessions socketsession.SocketSessionStore,
) *Handler {
	return &Handler{
		validator:  validator,
		chatStates: chatStates,
		devices:    devices,
		persist:    persist,
		dispatch:   dispatch,
		errors:     errors,
		sessions:   sessions,
	}
}

// Event returns the event-name constant this handler binds to.
func (Handler) Event() string { return event.DirectMessageClearSync }

// Bind installs the listener on s, wrapped by WithErrorRecovery so
// any panic or unexpected non-nil return translates into an
// INTERNAL_SERVER_ERROR emit to the originating socket.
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
// outcome (success, validation rejection); non-nil only for a
// chat-state delete, device lookup, persist or ack failure (the
// wrapper translates it into INTERNAL_SERVER_ERROR).
func (h *Handler) handle(ctx context.Context, socketID string, args []any) error {
	payload, decodeOK := decode(args)
	if !decodeOK {
		// TODO(observability): log decode failure server-side
		// (event=DIRECT_MESSAGE_CLEAR_SYNC, socket=socketID).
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

	// Identity from the per-socket session store. The registry-wide
	// auth middleware guarantees the entry is present; the !ok
	// branch covers the disconnect-cleanup race.
	session, ok := h.sessions.Get(socketID)
	if !ok {
		return nil
	}

	if err := h.chatStates.DeleteChatState(ctx, session.UserID, payload.ChatID); err != nil {
		return fmt.Errorf("direct-message-clear-sync: delete chat state: %w", err)
	}

	deviceIDs, err := h.devices.GetOtherUserDeviceIDs(ctx, session.UserID, session.DeviceID)
	if err != nil {
		return fmt.Errorf("direct-message-clear-sync: resolve other devices: %w", err)
	}

	if len(deviceIDs) == 0 {
		if err := h.emitAck(ctx, socketID); err != nil {
			return fmt.Errorf("direct-message-clear-sync: emit ack: %w", err)
		}
		return nil
	}

	persisted, err := h.persist.Persist(ctx, directmessage.ClearSyncDispatchInput{
		UserID:              session.UserID,
		OriginatingDeviceID: session.DeviceID,
		ChatID:              payload.ChatID,
		DeviceIDs:           deviceIDs,
	})
	if err != nil {
		return fmt.Errorf("direct-message-clear-sync: persist: %w", err)
	}

	// The events are durable now, so they are emitted even if the ack
	// emit fails; replay would deliver them anyway.
	ackErr := h.emitAck(ctx, socketID)
	h.persist.Emit(ctx, persisted)

	if ackErr != nil {
		return fmt.Errorf("direct-message-clear-sync: emit ack: %w", ackErr)
	}
	return nil
}

// emitAck sends the ACK to the originating socket. The payload is the
// zero-field struct; marshals to {}.
func (h *Handler) emitAck(ctx context.Context, socketID string) error {
	return h.dispatch.EmitLocal(
		ctx,
		socketID,
		response.Success(event.DirectMessageClearSyncAck, directmessage.DirectMessageClearSyncAckPayload{}),
	)
}

// decode pulls the first event argument out of Socket.IO's variadic
// args and unmarshals it into the DTO. Supports JSON.stringify
// (string / []byte) or a decoded map (default branch round-trips via
// Marshal+Unmarshal). Returns false on any decode failure so the caller
// surfaces a single BAD_REQUEST rather than partial state.
func decode(args []any) (directmessage.DirectMessageClearSyncPayload, bool) {
	var p directmessage.DirectMessageClearSyncPayload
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
