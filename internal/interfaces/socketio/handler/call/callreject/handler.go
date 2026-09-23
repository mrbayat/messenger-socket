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
//     B. the call exists but status is not pending — a decline answers
//     a RINGING call, so an already-accepted or already-terminal
//     call is no longer declinable.
//     Neither branch reveals which case occurred.
//
//  5. Transition call:room's status to rejected, BEFORE notifying
//     other envelope devices. On a write failure the flow aborts and
//     nobody is told, so the call keeps ringing and the callee's
//     retry re-runs everything; the retry is idempotent because
//     UpdateCallStatus no-ops once the status is already rejected.
//
//  6. Emit CALL_REJECTED:
//     - if the cancelling user is the caller → every envelope
//       receiverDeviceID (callee devices still ringing).
//     - otherwise → the caller's CallerDeviceID and every envelope
//       receiverDeviceID except the rejecting socket's device.
//
// Naming note: CALL_REJECTED is the same wire event name in both
// directions. This handler LISTENS for the client→server variant
// (the callee declining) over the socket.io event channel, and EMITS
// the server→device variant over the standard "message" channel to
// other envelope devices. They never collide — inbound is a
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

// Handler implements handler.Registrar for the inbound CALL_REJECTED
// event. Stateless beyond its injected dependencies:
//
//   - validator — structural payload validation (fail → BAD_REQUEST)
//   - sessions  — per-socket authenticated identity (the declining
//     user, who must be the call's callee)
//   - callState — Redis-backed call-room read
//   - dispatch  — directed routing (other envelope devices + local
//     notfound ACK)
//   - errors    — centralised SocketErrorResponder
type Handler struct {
	validator call.RejectCallValidator
	sessions  socketsession.SocketSessionStore
	callState call.CallStateStore
	dispatch  dispatcher.Dispatcher
	errors    domainsocketio.SocketErrorResponder
}

// NewHandler wires the handler from its dependencies.
func NewHandler(
	validator call.RejectCallValidator,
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
	senderUserID := session.UserID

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

	// The call room must exist; a miss emits the categorical
	// CALL_NOTFOUND. Any other error is a cache transport failure.
	callData, err := h.callState.RequireCall(ctx, callRoomID)
	if err != nil {
		slog.Warn("call:rejected not found", "socket_id", socketID, "user_id", senderUserID, "call_room_id", callRoomID, "error", err.Error())
		_ = h.dispatch.EmitLocal(ctx, socketID, response.Success(event.CallNotFound, call.CallRoomRef{CallRoomID: callRoomID}))
		return nil
	}
	// Status gate: a decline answers a RINGING call, so only pending
	// qualifies. A call that was already accepted (inprogress) or has
	// reached a terminal status collapses to the same CALL_NOTFOUND as a
	// missing room — no distinct lifecycle signal, and no chance for a
	// late or duplicate reject to overwrite the newer state.
	if !callData.Status.AllowsReject() {
		slog.Warn("call:rejected rejected; status not reject-able",
			"socket_id", socketID,
			"user_id", senderUserID,
			"call_room_id", callRoomID,
			"status", string(callData.Status),
		)
		_ = h.dispatch.EmitLocal(ctx, socketID, response.Success(event.CallNotFound, call.CallRoomRef{CallRoomID: callRoomID}))
		return nil
	}

	// Record the decline BEFORE notifying other envelope devices.
	// Ordering matters on the failure path: if the status write fails
	// we abort without telling anyone, leaving the call ringing so
	// the callee's retry re-runs the whole flow.
	//
	// The retry is idempotent: RequireCall still finds the room, and
	// UpdateCallStatus no-ops once the status is already rejected.
	if err := h.callState.UpdateCallStatus(ctx, callRoomID, call.CallStatusRejected); err != nil {
		return err
	}

	rejected := response.Success(event.CallRejected, call.CallRoomRef{
		CallRoomID: callRoomID,
	})
	if senderUserID == callData.CallerID {
		h.notifyEnvelopeDevices(ctx, socketID, callRoomID, "", callData, rejected)
	} else {
		h.notifyCallerDevice(ctx, socketID, callRoomID, callData, rejected)
		h.notifyEnvelopeDevices(ctx, socketID, callRoomID, session.DeviceID, callData, rejected)
	}

	slog.Info("call:rejected devices notified", "socket_id", socketID, "call_room_id", callRoomID, "caller_id", callData.CallerID, "sender_id", senderUserID)
	return nil
}

// notifyCallerDevice sends payload to the initiating caller device.
// An empty CallerDeviceID is skipped. Routing failure is logged and
// does not fail the reject.
func (h *Handler) notifyCallerDevice(
	ctx context.Context,
	socketID, callRoomID string,
	callData call.CallSignalingData,
	payload any,
) {
	if callData.CallerDeviceID == "" {
		return
	}
	if err := h.dispatch.RouteToDevice(ctx, callData.CallerID, callData.CallerDeviceID, payload); err != nil {
		slog.Warn("call:rejected: notify caller device failed; continuing",
			"socket_id", socketID,
			"call_room_id", callRoomID,
			"caller_id", callData.CallerID,
			"caller_device_id", callData.CallerDeviceID,
			"error", err.Error(),
		)
	}
}

// notifyEnvelopeDevices sends payload to every envelope
// receiverDeviceID. Empty ids and skipDeviceID are skipped.
// Per-target routing failures are logged and do not fail the reject.
func (h *Handler) notifyEnvelopeDevices(
	ctx context.Context,
	socketID, callRoomID, skipDeviceID string,
	callData call.CallSignalingData,
	payload any,
) {
	for _, env := range callData.Envelopes {
		if env.ReceiverDeviceID == "" || env.ReceiverDeviceID == skipDeviceID {
			continue
		}
		if err := h.dispatch.RouteToDevice(ctx, callData.CalleeID, env.ReceiverDeviceID, payload); err != nil {
			slog.Warn("call:rejected: notify envelope device failed; continuing",
				"socket_id", socketID,
				"call_room_id", callRoomID,
				"callee_id", callData.CalleeID,
				"receiver_device_id", env.ReceiverDeviceID,
				"error", err.Error(),
			)
		}
	}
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
