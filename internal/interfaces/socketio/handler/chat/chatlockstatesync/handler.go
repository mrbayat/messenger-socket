// Package chatlockstatesync contains the Socket.IO event handler
// for chat:lock:state — the originating-device endpoint for
// cross-device encrypted chat-lock synchronisation.
//
// Structural twin of chatfoldersync's handler, with two differences:
//
//   - Platform gate: only user.mobile may call; others get
//     ACCESS_DENIED before decode / validate work.
//   - Companion fanout event name is chat:lock:state:sync (distinct
//     from the inbound chat:lock:state); ack is chat:lock:state:ack.
//
// Flow:
//
//  1. Session + mobile gate (ACCESS_DENIED for non-mobile).
//  2. Decode a TOP-LEVEL JSON ARRAY of per-device {deviceId,
//     ciphertext} entries → BAD_REQUEST on failure.
//  3. Validate (1..2) → BAD_REQUEST on failure (no detail leaks;
//     the validation error is observability-only).
//  4. Persist: ONE DeviceEventStore AppendBatch with one
//     chat:lock:state:sync row per companion device of the user
//     (user_id = session user), the originating device excluded, all
//     sharing one syncedAt. No idempotency keys. Failure → return
//     an error, which WithErrorRecovery turns into
//     INTERNAL_SERVER_ERROR: no success ack and no emit. No target
//     left → no RPC.
//  5. ACK the originating socket with an EMPTY payload ({}) as
//     chat:lock:state:ack — the events are durable at this point.
//  6. Emit every event with its store-assigned deviceEventSeq.
//     Best-effort: replay recovers a failed emit.
//
// Handler-recovery contract: handle() returns nil for every HANDLED
// outcome (success, validation rejection, access denied). Non-nil —
// a persist or ack failure — is translated by WithErrorRecovery into
// INTERNAL_SERVER_ERROR without exposing the cause to the client.
package chatlockstatesync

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
	"socket-gateway-service/internal/application/service/chatlockstatesyncpersist"
	"socket-gateway-service/internal/application/socketsession"
	"socket-gateway-service/internal/domain/chat/chatlockstate"
	"socket-gateway-service/internal/domain/event"
	domainsocketio "socket-gateway-service/internal/domain/socketio"
	socketiohandler "socket-gateway-service/internal/interfaces/socketio/handler"
)

// Handler implements handler.Registrar for chat:lock:state.
// Stateless beyond its injected dependencies:
//
//   - persist   — one AppendBatch for all companion devices, then the
//     emit with the store-assigned seqs.
//   - dispatch  — EmitLocal for the ACK back to the originating
//     socket.
//   - errors    — centralised SocketErrorResponder for BAD_REQUEST /
//     ACCESS_DENIED (and indirectly, via WithErrorRecovery, for
//     INTERNAL_SERVER_ERROR).
//   - sessions  — per-socket session store; provides the
//     authenticated UserID + DeviceID + Role.
type Handler struct {
	persist  *chatlockstatesyncpersist.Service
	dispatch dispatcher.Dispatcher
	errors   domainsocketio.SocketErrorResponder
	sessions socketsession.SocketSessionStore
}

// NewHandler wires the handler from its dependencies.
func NewHandler(
	persist *chatlockstatesyncpersist.Service,
	dispatch dispatcher.Dispatcher,
	errors domainsocketio.SocketErrorResponder,
	sessions socketsession.SocketSessionStore,
) *Handler {
	return &Handler{
		persist:  persist,
		dispatch: dispatch,
		errors:   errors,
		sessions: sessions,
	}
}

// Event returns the inbound Socket.IO event name.
func (Handler) Event() string { return event.ChatLockState }

// Bind installs the listener on s, wrapped by WithErrorRecovery
// so any panic or unexpected non-nil return translates into an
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
// outcome (success, validation rejection, access denied); non-nil
// only for a persist or ack failure (the wrapper translates it into
// INTERNAL_SERVER_ERROR).
func (h *Handler) handle(ctx context.Context, socketID string, args []any) error {
	session, ok := h.sessions.Get(socketID)
	if !ok {
		return nil
	}
	if session.UserID == "" || session.DeviceID == "" {
		slog.Warn("chat-lock-state: malformed session (missing userId or deviceId)",
			"socket_id", socketID)
		_ = h.errors.EmitInternalError(ctx, socketID)
		return nil
	}
	// Mobile gate first — before decode / validate — so non-mobile
	// callers do no payload work and receive ACCESS_DENIED.
	if !socketsession.IsMobile(session.Role) {
		slog.Warn("chat-lock-state: access denied (non-mobile)",
			"user_id", session.UserID)
		_ = h.errors.EmitAccessDenied(ctx, socketID)
		return nil
	}

	payload, decodeOK := decode(args)
	if !decodeOK {
		_ = h.errors.EmitBadRequest(ctx, socketID)
		return nil
	}

	if err := payload.Validate(); err != nil {
		slog.WarnContext(ctx, "bad request: validation failed",
			slog.String("event", h.Event()),
			slog.String("socket_id", socketID),
			slog.Any("error", err),
			logkit.Component("socketio"),
		)
		_ = h.errors.EmitBadRequest(ctx, socketID)
		return nil
	}

	persisted, err := h.persist.Persist(ctx, chatlockstate.ChatLockStateDispatchInput{
		UserID:              session.UserID,
		OriginatingDeviceID: session.DeviceID,
		Ciphertexts:         payload,
	})
	if err != nil {
		return fmt.Errorf("chat-lock-state: persist: %w", err)
	}

	// Events are durable now, so they are emitted even if the ack
	// emit fails; replay would deliver them anyway. Ack payload is
	// the zero-field struct; marshals to {}.
	ackErr := h.dispatch.EmitLocal(
		ctx,
		socketID,
		response.Success(event.ChatLockStateAck, chatlockstate.ChatLockStateAckPayload{}),
	)
	h.persist.Emit(ctx, persisted)

	if ackErr != nil {
		return fmt.Errorf("chat-lock-state: emit ack: %w", ackErr)
	}
	return nil
}

// decode pulls the first event argument out of Socket.IO's
// variadic args and unmarshals it into the DTO. Supports JSON
// arrays as top-level payloads, JSON.stringify (string / []byte),
// or decoded []any (default branch round-trips via
// Marshal+Unmarshal). Returns false on any decode failure so the
// caller surfaces a single BAD_REQUEST.
func decode(args []any) (chatlockstate.ChatLockStatePayload, bool) {
	var p chatlockstate.ChatLockStatePayload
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
