// Package directmessagedeleteformesync contains the Socket.IO event
// handler for DIRECT_MESSAGE_DELETE_FOR_ME_SYNC. The handler is the
// originating-device endpoint for cross-device "delete for me"
// synchronisation:
//
//  1. Decodes + validates → BAD_REQUEST on failure (no detail
//     leaks; the validator's error is observability-only).
//
//  2. Captures the authenticated session (UserID + DeviceID). The
//     auth middleware (registry-wide via s.Use in the installer)
//     guarantees the session is present; the defensive !ok branch
//     covers the disconnect-cleanup race.
//
//  3. Hands off to the fanout dispatcher (sibling of
//     SenderDeviceSyncDispatcher). The dispatcher excludes the
//     originating device, emits the per-device ciphertext to each
//     companion device's UserDevice room, and isolates per-device
//     failures.
//
//  4. ACKs the originating socket with {chatId}.
//
// Strictly socket-side: no DB writes, no Kafka. The REST
// DeleteMessages endpoint owns the durable delete; this handler only
// synchronises the realtime UI across the originating user's own
// devices.
//
// Handler-recovery contract: handle() returns nil for ALL handled
// outcomes (success, validation rejection). Non-nil is reserved for
// genuinely unexpected failures the WithErrorRecovery wrapper should
// translate into INTERNAL_SERVER_ERROR.
package directmessagedeleteformesync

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
// DIRECT_MESSAGE_DELETE_FOR_ME_SYNC. Stateless beyond its injected
// dependencies:
//
//   - validator  — structural validation of the inbound DTO.
//   - dispatcher — fans the per-device tombstones to the user's
//     companion devices; excludes the originating device;
//     per-device failure isolation.
//   - emit       — single-socket emit for the ACK back to the
//     originating socket. The dispatcher owns the
//     multi-room fanout; the handler only uses emit for
//     the ACK.
//   - errors     — centralised SocketErrorResponder for the
//     BAD_REQUEST path (and indirectly, via the
//     WithErrorRecovery wrapper, for
//     INTERNAL_SERVER_ERROR on panics / unexpected
//     non-nil returns).
//   - sessions   — per-socket session store; provides the
//     authenticated UserID + DeviceID.
type Handler struct {
	validator  directmessage.DirectMessageDeleteForMeSyncValidator
	dispatcher directmessage.DirectMessageDeleteForMeSyncDispatcher
	dispatch   dispatcher.Dispatcher
	errors     domainsocketio.SocketErrorResponder
	sessions   socketsession.SocketSessionStore
}

// NewHandler wires the handler from its dependencies.
func NewHandler(
	validator directmessage.DirectMessageDeleteForMeSyncValidator,
	dispatcher directmessage.DirectMessageDeleteForMeSyncDispatcher,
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
func (Handler) Event() string { return event.DirectMessageDeleteForMeSync }

// Bind installs the listener on s, wrapped by WithErrorRecovery so
// any panic or unexpected non-nil return translates into an
// INTERNAL_SERVER_ERROR emit to the originating socket. No
// `defer recover()` inside handle() itself; centralisation lives in
// the wrapper.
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
		// (event=DIRECT_MESSAGE_DELETE_FOR_ME_SYNC, socket=socketID)
		// so a chronic client-side schema drift is detectable.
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

	// Identity from the per-socket session store. The registry-wide
	// auth middleware (s.Use in the installer) guarantees the entry
	// is present by the time this runs; the defensive !ok branch
	// covers the disconnect-cleanup race — silent no-op (the
	// middleware already emitted ACCESS_DENIED on its path; we don't
	// double-emit).
	session, ok := h.sessions.Get(socketID)
	if !ok {
		return nil
	}

	// Fan out to companion devices. Sequential within the
	// dispatcher; the originating device is excluded internally by
	// comparing each Messages[i].DeviceID against session.DeviceID.
	// Per-device emit failures are isolated inside the dispatcher.
	// Returns nil in the steady state — best-effort contract.
	if err := h.dispatcher.Dispatch(ctx, directmessage.DeleteForMeSyncDispatchInput{
		UserID:              session.UserID,
		OriginatingDeviceID: session.DeviceID,
		ChatID:              payload.ChatID,
		Messages:            payload.Messages,
	}); err != nil {
		// Per-device errors are already swallowed inside Dispatch;
		// any non-nil return here would be a genuinely unexpected
		// failure. Surface via WithErrorRecovery so observability
		// sees it.
		return fmt.Errorf("direct-message-delete-for-me-sync: dispatch: %w", err)
	}
	// ACK the originating socket. Single-field payload by spec —
	// just chatId. Emit failures here are best-effort (the client's
	// own retry flow covers it); log + continue.
	if err := h.dispatch.EmitLocal(
		ctx,
		socketID,
		response.Success(event.DirectMessageDeleteForMeSyncAck, directmessage.DirectMessageDeleteForMeSyncAckPayload{
			ChatID: payload.ChatID,
		}),
	); err != nil {
		// TODO(observability): log + metric ACK emit failure.
		// NEVER log the ciphertext; userId + chatId only.
		slog.WarnContext(ctx, "direct-message-delete-for-me-sync: ack emit failed", slog.String("user_id", session.UserID), slog.String("chat_id", payload.ChatID), slog.Any("err", err), logkit.Component("directmessagedeleteformesync"))
	}

	return nil
}

// decode pulls the first event argument out of Socket.IO's variadic
// args and unmarshals it into the DTO. Supports JSON objects or
// JSON.stringify (string / []byte). Returns false on any decode
// failure so the caller surfaces a single BAD_REQUEST rather than
// partial state.
func decode(args []any) (directmessage.DirectMessageDeleteForMeSyncPayload, bool) {
	var p directmessage.DirectMessageDeleteForMeSyncPayload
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
