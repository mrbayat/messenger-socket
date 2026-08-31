// Package callstatus contains the Socket.IO event handler for the
// inbound CALL_STATUS event — a party of the call reads the current
// state of a call room. Typical use: a client that was backgrounded,
// offline, or freshly reconnected needs to decide whether to restore
// its call UI, keep ringing, or drop the call. The orchestration:
//
//  1. Decode → BAD_REQUEST on failure.
//
//  2. Resolve the authenticated session (the !ok branch returns nil
//     silently — the auth middleware already emitted ACCESS_DENIED).
//
//  3. Validate the payload (callRoomId) → BAD_REQUEST.
//
//  4. Fetch the call state via RequireCall, then assert the asker is a
//     party of it. Two access-failure branches COLLAPSE to one
//     CALL_NOTFOUND response (same { callRoomId } data):
//     A. the call is missing / expired / ended-and-swept, OR
//     B. the user is NEITHER the caller NOR the callee.
//     Without B the event would be an oracle: any authenticated user
//     could probe arbitrary room ids and read back who is calling whom.
//
//     MEMBERSHIP IS DELIBERATELY *NOT* REQUIRED. Call membership is
//     only recorded on CALL_ACCEPT, so a RequireCallMember guard would
//     lock out the one caller that needs this event most — a callee
//     whose device is still ringing and wants to know whether the
//     invite is even alive. The broader caller-OR-callee tier is used
//     instead (same tier as the other lifecycle reads).
//
//  5. SINGLE EMIT — a projection of the stored record via
//     CALL_STATUS_ACK: { callType, chatType, status, callerId,
//     calleeId }. CallerDeviceID and Envelopes are withheld (the
//     envelopes are per-device E2EE blobs, the device id is routing
//     detail).
//
// Pure read: no media-service RPC, no Redis writes, no room broadcast,
// no socket-room change, no status transition.
package callstatus

import (
	"context"
	"encoding/json"
	"log/slog"
	"strings"

	"github.com/matfagroup/otelkit/logkit"

	"github.com/matfagroup/otelkit/wskit"
	"github.com/zishang520/socket.io/v2/socket"

	"socket-gateway-service/internal/application/response"
	"socket-gateway-service/internal/application/routing/dispatcher"
	"socket-gateway-service/internal/application/socketsession"
	"socket-gateway-service/internal/domain/call"
	"socket-gateway-service/internal/domain/event"
	domainsocketio "socket-gateway-service/internal/domain/socketio"
	socketiohandler "socket-gateway-service/internal/interfaces/socketio/handler"
)

// Handler implements handler.Registrar for the inbound CALL_STATUS
// event. Stateless beyond its injected dependencies:
//
//   - validator — structural payload validation (fail → BAD_REQUEST)
//   - sessions  — per-socket authenticated identity (caller OR callee)
//   - callState — Redis call-room read (RequireCall)
//   - dispatch  — single-socket emit (ack + call:notfound)
//   - errors    — centralised SocketErrorResponder
//
// There is no media client: this event never leaves the gateway.
type Handler struct {
	validator call.CallStatusValidator
	sessions  socketsession.SocketSessionStore
	callState call.CallStateStore
	dispatch  dispatcher.Dispatcher
	errors    domainsocketio.SocketErrorResponder
}

// NewHandler wires the handler from its dependencies.
func NewHandler(
	validator call.CallStatusValidator,
	sessions socketsession.SocketSessionStore,
	callState call.CallStateStore,
	dispatch dispatcher.Dispatcher,
	errors domainsocketio.SocketErrorResponder,
) *Handler {
	return &Handler{
		validator: validator,
		sessions:  sessions,
		callState: callState,
		dispatch:  dispatch,
		errors:    errors,
	}
}

// Event returns the event-name constant this handler binds to.
func (Handler) Event() string { return event.CallStatus }

// Bind installs the listener on s, wrapped by WithErrorRecovery so any
// panic or unexpected non-nil return becomes an INTERNAL_SERVER_ERROR
// emit to the originating socket.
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
	userID := session.UserID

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
	callRoomID := strings.TrimSpace(payload.CallRoomID)

	callData, err := h.callState.RequireCall(ctx, callRoomID)
	if err != nil {
		slog.Warn("call:status not found", "socket_id", socketID, "user_id", userID, "call_room_id", callRoomID, "error", err.Error())
		_ = h.dispatch.EmitLocal(ctx, socketID, response.Success(event.CallNotFound, call.CallRoomRef{CallRoomID: callRoomID}))
		return nil
	}

	// Outsiders get the SAME response as a missing room, so the event
	// cannot be used to enumerate live rooms or their parties.
	if !callData.IsParticipant(userID) {
		slog.Warn("call:status rejected; sender is not a party of the call", "socket_id", socketID, "user_id", userID, "call_room_id", callRoomID)
		_ = h.dispatch.EmitLocal(ctx, socketID, response.Success(event.CallNotFound, call.CallRoomRef{CallRoomID: callRoomID}))
		return nil
	}

	if err := h.dispatch.EmitLocal(ctx, socketID, response.Success(event.CallStatusAck, call.CallStatusAckData{
		CallType: callData.CallType,
		ChatType: callData.ChatType,
		Status:   callData.Status,
		CallerID: callData.CallerID,
		CalleeID: callData.CalleeID,
	})); err != nil {
		return err
	}

	slog.Info("call:status success", "socket_id", socketID, "user_id", userID, "call_room_id", callRoomID, "status", string(callData.Status))
	return nil
}

// decode pulls the first event argument out of Socket.IO's variadic
// args and unmarshals it into the DTO. Supports JSON objects or
// JSON.stringify (string / []byte). Returns false on any decode
// failure so the caller surfaces a single structural BAD_REQUEST.
func decode(args []any) (call.CallStatusPayload, bool) {
	var p call.CallStatusPayload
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
