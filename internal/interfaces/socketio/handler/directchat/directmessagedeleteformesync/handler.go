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
//  3. Persist: ONE DeviceEventStore AppendBatch with one
//     DIRECT_MESSAGE_DELETED_FOR_ME row per companion device of the
//     user (user_id = session user), the originating device excluded.
//     No idempotency keys. Failure → return an error, which the
//     WithErrorRecovery wrapper turns into INTERNAL_SERVER_ERROR: no
//     success ack and no emit; a client retry appends fresh rows. No
//     target left → no RPC.
//
//  4. ACKs the originating socket with {chatId} — the tombstones are
//     durable at this point.
//
//  5. Emits every tombstone with its store-assigned deviceEventSeq.
//     Best-effort: replay recovers a failed emit.
//
// Only the user's OWN devices are targets; the chat partner is not.
//
// Handler-recovery contract: handle() returns nil for every HANDLED
// outcome (success, validation rejection). Non-nil — a persist or ack
// failure — is translated by WithErrorRecovery into
// INTERNAL_SERVER_ERROR without exposing the cause to the client.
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
	"socket-gateway-service/internal/application/service/directmessagedeleteformepersist"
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
//   - validator — structural validation of the inbound DTO.
//   - persist   — one AppendBatch for all companion devices, then the
//     emit with the store-assigned seqs.
//   - dispatch  — EmitLocal for the ACK back to the originating
//     socket.
//   - errors    — centralised SocketErrorResponder for the
//     BAD_REQUEST path (and indirectly, via the
//     WithErrorRecovery wrapper, for INTERNAL_SERVER_ERROR).
//   - sessions  — per-socket session store; provides the
//     authenticated UserID + DeviceID.
type Handler struct {
	validator directmessage.DirectMessageDeleteForMeSyncValidator
	persist   *directmessagedeleteformepersist.Service
	dispatch  dispatcher.Dispatcher
	errors    domainsocketio.SocketErrorResponder
	sessions  socketsession.SocketSessionStore
}

// NewHandler wires the handler from its dependencies.
func NewHandler(
	validator directmessage.DirectMessageDeleteForMeSyncValidator,
	persist *directmessagedeleteformepersist.Service,
	dispatch dispatcher.Dispatcher,
	errors domainsocketio.SocketErrorResponder,
	sessions socketsession.SocketSessionStore,
) *Handler {
	return &Handler{
		validator: validator,
		persist:   persist,
		dispatch:  dispatch,
		errors:    errors,
		sessions:  sessions,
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

// handle is the inner handler body. Returns nil for every HANDLED
// outcome (success, validation rejection); non-nil only for a persist
// or ack failure (the wrapper translates it into
// INTERNAL_SERVER_ERROR).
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
	// auth middleware (s.Use in the installer) guarantees the entry
	// is present by the time this runs; the defensive !ok branch
	// covers the disconnect-cleanup race — silent no-op (the
	// middleware already emitted ACCESS_DENIED on its path; we don't
	// double-emit).
	session, ok := h.sessions.Get(socketID)
	if !ok {
		return nil
	}

	persisted, err := h.persist.Persist(ctx, directmessage.DeleteForMeSyncDispatchInput{
		UserID:              session.UserID,
		OriginatingDeviceID: session.DeviceID,
		ChatID:              payload.ChatID,
		Messages:            payload.Messages,
	})
	if err != nil {
		return fmt.Errorf("direct-message-delete-for-me-sync: persist: %w", err)
	}

	// The tombstones are durable now, so they are emitted even if the
	// ack emit fails; replay would deliver them anyway.
	ackErr := h.dispatch.EmitLocal(
		ctx,
		socketID,
		response.Success(event.DirectMessageDeleteForMeSyncAck, directmessage.DirectMessageDeleteForMeSyncAckPayload{
			ChatID: payload.ChatID,
		}),
	)
	h.persist.Emit(ctx, persisted)

	if ackErr != nil {
		return fmt.Errorf("direct-message-delete-for-me-sync: emit ack: %w", ackErr)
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
