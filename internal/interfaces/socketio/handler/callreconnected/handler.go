// Package callreconnected contains the Socket.IO event handler for the
// inbound CALL_RECONNECTED event — a participant announces that their
// media/signaling path recovered mid-call. The orchestration is:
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
//  4. Fetch the call state. Access-failure branches COLLAPSE to one
//     CALL_NOTFOUND response (same { callRoomId } data) so call
//     existence / terminal status cannot be probed:
//     A. the call is missing (expired/never created), OR
//     B. the call exists but status is not pending|inprogress
//     (e.g. ended).
//
//  5. Run two INDEPENDENT I/O operations concurrently (errgroup):
//     - the media gRPC LeaveRoom RPC, which drops the reconnecting
//     device's stale mediasoup peer so the client can re-run the
//     join / transport / produce sequence against a clean slate, and
//     - listing the call members EXCLUDING the reconnecting session's
//     deviceId (the fan-out targets).
//     If EITHER errors at the transport level the whole flow aborts (→
//     INTERNAL_SERVER_ERROR via the recovery wrapper); no fan-out
//     happens.
//
//     The reconnecting device is deliberately NOT removed from
//     call:members — it stays a participant across the reconnect, so
//     the member-gated media events it fires next still pass.
//
//  6. The gRPC bool-success result is the proto's anti-pattern. On
//     success=false we LOG and PROCEED anyway (the peer is being torn
//     down for a re-join regardless; partial media-service state is
//     acceptable) — same choice as CALL_LEAVED, the opposite of
//     CALL_MUTE_TOGGLE.
//
//  7. Fan out CALL_RECONNECTED with { callRoomId } to each member via
//     directed routing (RouteToDevice). A per-target routing failure is
//     logged and does NOT abort the fan-out to the others.
//
// Handler-recovery contract: handle() returns nil for ALL handled
// outcomes (success, decode/validation rejection, not-found). Non-nil
// is reserved for genuinely unexpected failures (gRPC / cache transport
// errors) which the WithErrorRecovery wrapper translates into a generic
// INTERNAL_SERVER_ERROR.
package callreconnected

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"strings"

	"github.com/matfagroup/otelkit/logkit"

	"github.com/matfagroup/otelkit/wskit"
	"github.com/zishang520/socket.io/v2/socket"
	"golang.org/x/sync/errgroup"

	"socket-gateway-service/internal/application/port"
	"socket-gateway-service/internal/application/response"
	"socket-gateway-service/internal/application/routing/dispatcher"
	"socket-gateway-service/internal/application/socketsession"
	"socket-gateway-service/internal/domain/call"
	"socket-gateway-service/internal/domain/event"
	domainsocketio "socket-gateway-service/internal/domain/socketio"
	mediapb "socket-gateway-service/internal/infrastructure/grpc/gen/media/v1"
	socketiohandler "socket-gateway-service/internal/interfaces/socketio/handler"
)

// Handler implements handler.Registrar for the inbound CALL_RECONNECTED
// event. Stateless beyond its injected dependencies:
//
//   - validator — structural payload validation (fail → BAD_REQUEST)
//   - sessions  — per-socket authenticated identity
//   - callState — Redis call-room read + ListCallMembers
//   - media     — media gRPC client (LeaveRoom drops the stale peer)
//   - dispatch  — directed routing to other call members
//   - errors    — centralised SocketErrorResponder
type Handler struct {
	validator call.ReconnectedCallValidator
	sessions  socketsession.SocketSessionStore
	callState call.CallStateStore
	media     port.MediaClient
	dispatch  dispatcher.Dispatcher
	errors    domainsocketio.SocketErrorResponder
}

// NewHandler wires the handler from its dependencies.
func NewHandler(
	validator call.ReconnectedCallValidator,
	sessions socketsession.SocketSessionStore,
	callState call.CallStateStore,
	media port.MediaClient,
	dispatch dispatcher.Dispatcher,
	errors domainsocketio.SocketErrorResponder,
) *Handler {
	return &Handler{
		validator: validator,
		sessions:  sessions,
		callState: callState,
		media:     media,
		dispatch:  dispatch,
		errors:    errors,
	}
}

// Event returns the event-name constant this handler binds to. The
// outbound fan-out reuses the same event name.
func (Handler) Event() string { return event.CallReconnected }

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
	fmt.Println("callreconnected >>>>>>")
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

	// The call room must exist; a miss emits the categorical
	// CALL_NOTFOUND. Any other error is a cache transport failure.
	callData, err := h.callState.RequireCall(ctx, callRoomID)
	if err != nil {
		slog.Warn("call:reconnected not found", "socket_id", socketID, "user_id", userID, "call_room_id", callRoomID, "error", err.Error())
		_ = h.dispatch.EmitLocal(ctx, socketID, response.Success(event.CallNotFound, call.CallRoomRef{CallRoomID: callRoomID}))
		return nil
	}

	// Status gate: reconnect is only meaningful while the call is
	// pending or inprogress. An ended (or unknown) status collapses to
	// the same CALL_NOTFOUND as a missing room.
	if !callData.Status.AllowsAccept() {
		slog.Warn("call:reconnected rejected; status not accept-able",
			"socket_id", socketID,
			"user_id", userID,
			"call_room_id", callRoomID,
			"status", string(callData.Status),
		)
		_ = h.dispatch.EmitLocal(ctx, socketID, response.Success(event.CallNotFound, call.CallRoomRef{CallRoomID: callRoomID}))
		return nil
	}

	// Independent I/O in parallel: tear down the reconnecting user's
	// stale media peer AND resolve the fan-out targets. The members
	// list EXCLUDES the reconnecting device — it already knows. A
	// transport error in either aborts (→ INTERNAL_SERVER_ERROR via the
	// wrapper) before any fan-out.
	//
	// The reconnecting device stays in call:members: it is still a
	// participant, and the member-gated media events it fires next
	// (CALL_JOIN_WITH_WEBRTC, CALL_PRODUCE, ...) must still pass.
	var (
		leaveResp *mediapb.LeaveRoomResponse
		members   []call.CallMember
	)
	g, gctx := errgroup.WithContext(ctx)
	g.Go(func() error {
		resp, lErr := h.media.LeaveRoom(gctx, &mediapb.LeaveRoomRequest{RoomId: callRoomID, DeviceId: session.DeviceID})
		if lErr != nil {
			return lErr
		}
		leaveResp = resp
		return nil
	})
	g.Go(func() error {
		list, lErr := h.callState.ListCallMembers(gctx, callRoomID, session.DeviceID)
		if lErr != nil {
			return lErr
		}
		members = list
		return nil
	})
	if err := g.Wait(); err != nil {
		return err
	}

	// bool-success anti-pattern: on false we LOG and PROCEED (the peer
	// is torn down for a re-join regardless; partial media-service state
	// is acceptable).
	if !leaveResp.GetSuccess() {
		slog.Warn("call:reconnected: media LeaveRoom returned success=false; proceeding",
			"socket_id", socketID,
			"user_id", userID,
			"call_room_id", callRoomID,
		)
	}

	// Fan out CALL_RECONNECTED to the other call members via directed
	// routing. A per-target routing failure is logged and does NOT abort
	// the fan-out to the others.
	msg := response.Success(event.CallReconnected, call.CallRoomRef{CallRoomID: callRoomID})
	for _, m := range members {
		if err := h.dispatch.RouteToDevice(ctx, m.UserID, m.DeviceID, msg); err != nil {
			slog.Warn("call:reconnected: route to member failed; continuing",
				"socket_id", socketID,
				"call_room_id", callRoomID,
				"member_user_id", m.UserID,
				"member_device_id", m.DeviceID,
				"error", err.Error(),
			)
		}
	}

	slog.Info("call:reconnected members notified",
		"socket_id", socketID,
		"user_id", userID,
		"call_room_id", callRoomID,
		"member_count", len(members),
	)
	return nil
}

// decode pulls the first event argument out of Socket.IO's variadic
// args and unmarshals it into the DTO. Supports JSON objects or
// JSON.stringify (string / []byte). Returns false on any decode
// failure so the caller surfaces a single structural BAD_REQUEST.
func decode(args []any) (call.ReconnectedCallPayload, bool) {
	var p call.ReconnectedCallPayload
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
