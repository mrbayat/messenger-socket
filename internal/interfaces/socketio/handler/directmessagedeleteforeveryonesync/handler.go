// Package directmessagedeleteforeveryonesync contains the Socket.IO
// event handler for DIRECT_MESSAGE_DELETE_FOR_EVERYONE_SYNC. The
// handler is the originating-(sender)-device endpoint for dual-user
// "delete for everyone" synchronisation:
//
//  1. Decodes + validates → BAD_REQUEST on failure (no detail
//     leaks; the validator's error is observability-only).
//
//  2. Captures the authenticated session (the sender's UserID +
//     DeviceID). The auth middleware (registry-wide via s.Use in
//     the installer) guarantees the session is present; the
//     defensive !ok branch covers the disconnect-cleanup race.
//
//  3. Hands off to the fanout dispatcher (sibling of
//     DirectMessageDeleteForMeSyncDispatcher). The dispatcher
//     routes each Messages[i] to either the sender's own device
//     room (IsSenderCompanion == true) or the receiver's device
//     room (IsSenderCompanion == false), excludes the originating
//     device (companion-gated), and isolates per-device failures.
//
//  4. ACKs the originating socket with {chatId}.
//
// Strictly socket-side: no DB writes, no Kafka. The REST
// DeleteMessages endpoint owns the durable delete; this handler
// only synchronises the realtime UI across every affected device.
//
// Handler-recovery contract: handle() returns nil for ALL handled
// outcomes (success, validation rejection). Non-nil is reserved for
// genuinely unexpected failures the WithErrorRecovery wrapper
// should translate into INTERNAL_SERVER_ERROR.
package directmessagedeleteforeveryonesync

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
// DIRECT_MESSAGE_DELETE_FOR_EVERYONE_SYNC. Stateless beyond its
// injected dependencies; mirrors the delete-for-me sync handler's
// shape exactly (dispatcher type is the only differing dependency).
type Handler struct {
	validator  directmessage.DirectMessageDeleteForEveryoneSyncValidator
	dispatcher directmessage.DirectMessageDeleteForEveryoneSyncDispatcher
	dispatch   dispatcher.Dispatcher
	errors     domainsocketio.SocketErrorResponder
	sessions   socketsession.SocketSessionStore
}

// NewHandler wires the handler from its dependencies.
func NewHandler(
	validator directmessage.DirectMessageDeleteForEveryoneSyncValidator,
	dispatcher directmessage.DirectMessageDeleteForEveryoneSyncDispatcher,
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
func (Handler) Event() string { return event.DirectMessageDeleteForEveryoneSync }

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
		// (event=DIRECT_MESSAGE_DELETE_FOR_EVERYONE_SYNC,
		// socket=socketID).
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
	// branch covers the disconnect-cleanup race — silent no-op (the
	// middleware already emitted ACCESS_DENIED on its path).
	session, ok := h.sessions.Get(socketID)
	if !ok {
		return nil
	}

	// Fan out. Sequential within the dispatcher; per-device emit
	// failures are isolated; originating device is excluded
	// internally (companion-gated). Returns nil in the steady state.
	if err := h.dispatcher.Dispatch(ctx, directmessage.DeleteForEveryoneSyncDispatchInput{
		SenderUserID:        session.UserID,
		OriginatingDeviceID: session.DeviceID,
		ReceiverID:          payload.ReceiverID,
		ChatID:              payload.ChatID,
		Messages:            payload.Messages,
	}); err != nil {
		// Per-device errors are already swallowed inside Dispatch;
		// any non-nil return here would be genuinely unexpected.
		return fmt.Errorf("direct-message-delete-for-everyone-sync: dispatch: %w", err)
	}

	// ACK the originating socket. Single-field payload by spec.
	// Emit failures here are best-effort; log + continue.
	if err := h.dispatch.EmitLocal(
		ctx,
		socketID,
		response.Success(event.DirectMessageDeleteForEveryoneSyncAck, directmessage.DirectMessageDeleteForEveryoneSyncAckPayload{
			ChatID: payload.ChatID,
		}),
	); err != nil {
		// TODO(observability): log + metric ACK emit failure.
		// NEVER log the ciphertext; senderUserId + receiverId +
		// chatId only.
		slog.WarnContext(ctx, "direct-message-delete-for-everyone-sync: ack emit failed", slog.String("sender_user_id", session.UserID), slog.String("receiver_id", payload.ReceiverID), slog.String("chat_id", payload.ChatID), slog.Any("err", err), logkit.Component("directmessagedeleteforeveryonesync"))
	}

	return nil
}

// decode pulls the first event argument out of Socket.IO's variadic
// args and unmarshals it into the DTO. Supports JSON objects or
// JSON.stringify (string / []byte). Returns false on any decode
// failure so the caller surfaces a single BAD_REQUEST rather than
// partial state.
func decode(args []any) (directmessage.DirectMessageDeleteForEveryoneSyncPayload, bool) {
	var p directmessage.DirectMessageDeleteForEveryoneSyncPayload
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
