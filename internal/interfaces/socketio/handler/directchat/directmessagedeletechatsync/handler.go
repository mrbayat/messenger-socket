// Package directmessagedeletechatsync contains the Socket.IO event
// handler for DIRECT_MESSAGE_DELETE_CHAT_SYNC. The handler is the
// originating-device endpoint for cross-device chat-delete
// synchronisation:
//
//  1. Decodes a TOP-LEVEL JSON ARRAY of per-device {deviceId,
//     ciphertext} entries → BAD_REQUEST on failure. NO wrapping
//     object and NO chatId at the wire level.
//
//  2. Validates → BAD_REQUEST on failure.
//
//  3. Captures the authenticated session (UserID + DeviceID).
//
//  4. Hands off to the fanout dispatcher (sibling of
//     DirectMessageClearSyncDispatcher). The dispatcher excludes
//     the originating device, emits each ciphertext to its
//     companion device's UserDevice room, and isolates per-device
//     failures. SenderDeviceID is populated on the wire from
//     session.DeviceID (via the dispatcher's OriginatingDeviceID
//     input field).
//
//  5. ACKs the originating socket with an EMPTY payload ({}).
//
// Strictly socket-side: no DB writes, no Kafka. The
// durable chat-delete operation is owned by a separate REST
// endpoint; this handler only synchronises the realtime UI.
//
// Distinct from DIRECT_MESSAGE_DELETE_FOR_ME_SYNC and
// DIRECT_MESSAGE_DELETE_FOR_EVERYONE_SYNC, which delete specific
// MESSAGES (have chatId + per-message wrapping payload).
//
// Handler-recovery contract: handle() returns nil for ALL handled
// outcomes. Non-nil is reserved for genuinely unexpected failures.
package directmessagedeletechatsync

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"

	"github.com/matfagroup/otelkit/logkit"
	"github.com/matfagroup/otelkit/wskit"
	"github.com/zishang520/socket.io/v2/socket"

	"socket-gateway-service/internal/application/response"
	"socket-gateway-service/internal/application/routing/dispatcher"
	"socket-gateway-service/internal/application/socketsession"
	"socket-gateway-service/internal/domain/chat/directmessage"
	"socket-gateway-service/internal/domain/event"
	domainsocketio "socket-gateway-service/internal/domain/socketio"
	socketiohandler "socket-gateway-service/internal/interfaces/socketio/handler"
)

// Handler implements handler.Registrar for
// DIRECT_MESSAGE_DELETE_CHAT_SYNC. Stateless beyond its injected
// dependencies. Mirrors the clear-sync handler's dependency shape
// exactly.
type Handler struct {
	validator  directmessage.DirectMessageDeleteChatSyncValidator
	dispatcher directmessage.DirectMessageDeleteChatSyncDispatcher
	dispatch   dispatcher.Dispatcher
	errors     domainsocketio.SocketErrorResponder
	sessions   socketsession.SocketSessionStore
}

// NewHandler wires the handler from its dependencies.
func NewHandler(
	validator directmessage.DirectMessageDeleteChatSyncValidator,
	dispatcher directmessage.DirectMessageDeleteChatSyncDispatcher,
	dispatch dispatcher.Dispatcher,
	errors domainsocketio.SocketErrorResponder,
	sessions socketsession.SocketSessionStore,
) *Handler {
	return &Handler{
		validator:  validator,
		dispatcher: dispatcher,
		dispatch:   dispatch,
		errors:     errors,
		sessions:   sessions,
	}
}

// Event returns the event-name constant this handler binds to.
func (Handler) Event() string { return event.DirectMessageDeleteChatSync }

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

// handle is the inner handler body. Returns nil for every handled
// outcome; reserves non-nil for unexpected failures the wrapper
// should translate into INTERNAL_SERVER_ERROR.
func (h *Handler) handle(ctx context.Context, socketID string, args []any) error {
	payload, decodeOK := decode(args)
	if !decodeOK {
		// TODO(observability): log decode failure server-side
		// (event=DIRECT_MESSAGE_DELETE_CHAT_SYNC, socket=socketID).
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
	// auth middleware guarantees the entry; the !ok branch covers
	// the disconnect-cleanup race.
	session, ok := h.sessions.Get(socketID)
	if !ok {
		return nil
	}

	// Fan out to companion devices. Sequential within the
	// dispatcher; originating device excluded internally; per-device
	// emit failures isolated. SenderDeviceID is populated on the
	// wire from OriginatingDeviceID inside the dispatcher.
	if err := h.dispatcher.Dispatch(ctx, directmessage.DeleteChatSyncDispatchInput{
		UserID:              session.UserID,
		OriginatingDeviceID: session.DeviceID,
		Ciphertexts:         payload,
	}); err != nil {
		return fmt.Errorf("direct-message-delete-chat-sync: dispatch: %w", err)
	}

	// ACK the originating socket with EMPTY payload by spec. The
	// named DirectMessageDeleteChatSyncAckPayload type is the
	// zero-field struct; marshals to {}.
	if err := h.dispatch.EmitLocal(
		ctx,
		socketID,
		response.Success(event.DirectMessageDeleteChatSyncAck, directmessage.DirectMessageDeleteChatSyncAckPayload{}),
	); err != nil {
		// TODO(observability): log + metric ACK emit failure.
		// NEVER log the ciphertext.
		slog.WarnContext(ctx, "direct-message-delete-chat-sync: ack emit failed", slog.String("user_id", session.UserID), slog.Any("err", err), logkit.Component("directmessagedeletechatsync"))
	}

	return nil
}

// decode pulls the first event argument out of Socket.IO's variadic
// args and unmarshals it into the DTO. Supports JSON arrays as
// top-level payloads (Go's encoding/json handles a slice target
// natively), JSON.stringify (string / []byte), or decoded []any
// (default branch round-trips via Marshal+Unmarshal). Returns false
// on any decode failure so the caller surfaces a single BAD_REQUEST.
func decode(args []any) (directmessage.DirectMessageDeleteChatSyncPayload, bool) {
	var p directmessage.DirectMessageDeleteChatSyncPayload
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
