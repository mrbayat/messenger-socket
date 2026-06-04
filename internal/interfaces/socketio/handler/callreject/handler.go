// Package callreject contains the Socket.IO event handler for the
// INBOUND CALL_REJECTED event — the callee declines a call they
// received via CALL_INCOMING. The orchestration is:
//
//  1. Decode → BAD_REQUEST on failure.
//
//  2. Resolve the authenticated session. The auth middleware
//     guarantees an entry by the time this runs and already emitted
//     ACCESS_DENIED otherwise; the defensive !ok branch returns nil
//     silently (no double-emit).
//
//  3. Validate the payload → BAD_REQUEST on failure.
//
//  4. Fetch the call state. Two access-failure branches COLLAPSE to
//     one CALL_NOTFOUND response (same { callRoomId } data) so call
//     existence / participant identity cannot be probed:
//     A. the call is missing (expired/ended/never created), OR
//     B. the call exists but the sender is NOT its callee.
//     Neither branch reveals which case occurred.
//
//  5. The sender IS the callee → transition the call status
//     ringing → rejected, then emit the server→caller CALL_REJECTED
//     to the original CALLER's personal room (all the caller's
//     devices) so they learn the call was declined.
//
// Naming note: CALL_REJECTED is the same wire event name in both
// directions. This handler LISTENS for the client→server variant
// (the callee declining) over the socket.io event channel, and EMITS
// the server→caller variant over the standard "message" channel to a
// DIFFERENT user (the caller). They never collide — inbound is a
// socket.io event, outbound is a response envelope frame.
//
// Handler-recovery contract: handle() returns nil for ALL handled
// outcomes (success, decode/validation rejection, not-found). Non-nil
// is reserved for genuinely unexpected failures (cache transport
// errors) which the WithErrorRecovery wrapper translates into a
// generic INTERNAL_SERVER_ERROR.
package callreject

import (
	"context"
	"encoding/json"

	"github.com/zishang520/socket.io/v2/socket"

	"socket-gateway-service/internal/application/port"
	"socket-gateway-service/internal/application/response"
	"socket-gateway-service/internal/application/socketsession"
	"socket-gateway-service/internal/domain/call"
	"socket-gateway-service/internal/domain/chat/room"
	"socket-gateway-service/internal/domain/event"
	domainsocketio "socket-gateway-service/internal/domain/socketio"
	socketiohandler "socket-gateway-service/internal/interfaces/socketio/handler"
	"socket-gateway-service/pkg/logger"
)

// Handler implements handler.Registrar for the inbound CALL_REJECTED
// event. Stateless beyond its injected dependencies:
//
//   - validator — structural payload validation (fail → BAD_REQUEST)
//   - sessions  — per-socket authenticated identity (the declining
//     user, who must be the call's callee)
//   - callState — Redis-backed call-room read + status transition
//   - emit      — single-socket (notfound) + room (caller notify) emit
//   - errors    — centralised SocketErrorResponder
type Handler struct {
	validator call.RejectCallValidator
	sessions  socketsession.SocketSessionStore
	callState call.CallStateStore
	emit      port.Emitter
	errors    domainsocketio.SocketErrorResponder
}

// NewHandler wires the handler from its dependencies.
func NewHandler(
	validator call.RejectCallValidator,
	sessions socketsession.SocketSessionStore,
	callState call.CallStateStore,
	emit port.Emitter,
	errors domainsocketio.SocketErrorResponder,
) *Handler {
	return &Handler{
		validator: validator,
		sessions:  sessions,
		callState: callState,
		emit:      emit,
		errors:    errors,
	}
}

// Event returns the event-name constant this handler binds to. This
// is the INBOUND CALL_REJECTED (callee declines); the outbound
// notification reuses the same name but is emitted via the response
// envelope, not this listener.
func (Handler) Event() string { return event.CallRejected }

// Bind installs the listener on s, wrapped by WithErrorRecovery so any
// panic or unexpected non-nil return becomes an INTERNAL_SERVER_ERROR
// emit to the originating socket.
func (h *Handler) Bind(s *socket.Socket) {
	socketID := string(s.Id())
	wrapped := socketiohandler.WithErrorRecovery(h.handle, h.errors, h.Event())
	s.On(h.Event(), func(args ...any) {
		_ = wrapped(context.Background(), socketID, args)
	})
}

// handle is the inner handler body. See the package doc for the
// step-by-step flow + the nil/non-nil return contract.
func (h *Handler) handle(ctx context.Context, socketID string, args []any) error {
	payload, decodeOK := decode(args)
	if !decodeOK {
		_ = h.errors.EmitBadRequest(ctx, socketID)
		return nil
	}

	session, ok := h.sessions.Get(socketID)
	if !ok {
		return nil
	}
	senderUserID := session.UserID

	if err := h.validator.Validate(payload); err != nil {
		_ = err
		_ = h.errors.EmitBadRequest(ctx, socketID)
		return nil
	}
	callRoomID := payload.CallRoomID

	callData, found, err := h.callState.GetCall(ctx, callRoomID)
	if err != nil {
		return err
	}

	// Branch A: call missing. Branch B: sender is not the callee.
	// BOTH collapse to the identical CALL_NOTFOUND response so neither
	// call existence nor participant identity can be probed. The
	// foreign-sender log records the FACT only — never callerId/
	// calleeId, which is the very leakage this collapse prevents.
	if !found {
		logger.Info("call:rejected not found (missing)", "socket_id", socketID, "sender_user_id", senderUserID, "call_room_id", callRoomID)
		_ = h.emit.EmitToSocket(ctx, socketID, response.Success(event.CallNotFound, call.CallRoomRef{CallRoomID: callRoomID}))
		return nil
	}
	if callData.CalleeID != senderUserID {
		logger.Warn("call:rejected not found (sender is not the callee)", "socket_id", socketID, "sender_user_id", senderUserID, "call_room_id", callRoomID)
		_ = h.emit.EmitToSocket(ctx, socketID, response.Success(event.CallNotFound, call.CallRoomRef{CallRoomID: callRoomID}))
		return nil
	}

	// Authorised: transition ringing → rejected BEFORE notifying the
	// caller, so a late caller-side event reads the terminal state.
	if err := h.callState.UpdateCallStatus(ctx, callRoomID, call.CallStatusRejected); err != nil {
		return err
	}

	// Notify the original CALLER's personal room (all their devices).
	// NOT the callee (who just declined), NOT the sender socket.
	if err := h.emit.EmitToRoom(ctx, room.UserPersonal(callData.CallerID), response.Success(event.CallRejected, call.CallRoomRef{
		CallRoomID: callRoomID,
	})); err != nil {
		return err
	}

	logger.Info("call:rejected caller notified", "socket_id", socketID, "call_room_id", callRoomID, "caller_id", callData.CallerID, "callee_id", senderUserID)
	return nil
}

// decode pulls the first event argument out of Socket.IO's variadic
// args and unmarshals it into the DTO. Supports JSON objects or
// JSON.stringify (string / []byte). Returns false on any decode
// failure so the caller surfaces a single structural BAD_REQUEST.
func decode(args []any) (call.RejectCallPayload, bool) {
	var p call.RejectCallPayload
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
