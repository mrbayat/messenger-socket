// Package calljoin contains the Socket.IO event handler for the
// inbound CALL_JOIN event — a participant (caller OR callee) joins the
// media room after the call was accepted. The orchestration is:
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
//     B. the user is NEITHER the caller NOR the callee.
//     Note the BROADER ownership than CALL_REJECTED/CALL_ACCEPT
//     (callee-only): a join is valid for both call participants.
//
//  5. Ensure the media room exists via the media gRPC CreateRoom RPC
//     (idempotent on the call room id; returns the router's RTP
//     capabilities).
//
//  6. Join the socket to the call's Socket.IO room AFTER CreateRoom
//     succeeds — so a failed CreateRoom never leaves a socket in the
//     room without RTP capabilities. This is the FIRST call event
//     that puts the socket into the call room; future in-call SFU
//     signaling broadcasts there.
//
//  7. Emit CALL_JOIN_ACK to the joining socket ONLY (per-device): the
//     RTP capabilities are this device's to load into mediasoup.
//
// Re-joins are idempotent: RoomJoiner.Join is a no-op for an
// already-joined socket, and CreateRoom is idempotent on the room id.
// call:members is populated on CALL_ACCEPT, not here.
//
// Handler-recovery contract: handle() returns nil for ALL handled
// outcomes (success, decode/validation rejection, not-found). Non-nil
// is reserved for genuinely unexpected failures (gRPC / cache / room
// transport errors) which the WithErrorRecovery wrapper translates into
// a generic INTERNAL_SERVER_ERROR.
package calljoin

import (
	"context"
	"encoding/json"
	"log/slog"
	"strings"

	"github.com/matfagroup/otelkit/logkit"

	"github.com/matfagroup/otelkit/wskit"
	"github.com/zishang520/socket.io/v2/socket"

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

// Handler implements handler.Registrar for the inbound CALL_JOIN
// event. Stateless beyond its injected dependencies:
//
//   - validator — structural payload validation (fail → BAD_REQUEST)
//   - sessions  — per-socket authenticated identity (the joining user,
//     who must be the call's caller OR callee)
//   - callState — Redis call-room read
//   - media     — media gRPC client (CreateRoom → router RTP caps)
//   - rooms     — Socket.IO room-membership port (joins the call room)
//   - emit      — single-socket (ack / notfound) emit
//   - errors    — centralised SocketErrorResponder
type Handler struct {
	validator call.JoinCallValidator
	sessions  socketsession.SocketSessionStore
	callState call.CallStateStore
	media     port.MediaClient
	rooms     port.RoomJoiner
	emit      port.Emitter
	dispatch  dispatcher.Dispatcher
	errors    domainsocketio.SocketErrorResponder
}

// NewHandler wires the handler from its dependencies.
func NewHandler(
	validator call.JoinCallValidator,
	sessions socketsession.SocketSessionStore,
	callState call.CallStateStore,
	media port.MediaClient,
	rooms port.RoomJoiner,
	emit port.Emitter,
	dispatch dispatcher.Dispatcher,
	errors domainsocketio.SocketErrorResponder,
) *Handler {
	return &Handler{
		validator: validator,
		sessions:  sessions,
		callState: callState,
		media:     media,
		rooms:     rooms,
		emit:      emit,
		dispatch:  dispatch,
		errors:    errors,
	}
}

// Event returns the event-name constant this handler binds to (the
// inbound CALL_JOIN; the outbound CALL_JOIN_ACK is emitted via the
// response envelope, not this listener).
func (Handler) Event() string { return event.CallJoin }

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

	// The call room must exist; a miss emits the categorical
	// CALL_NOTFOUND. Any other error is a cache transport failure.
	if _, err := h.callState.RequireCall(ctx, callRoomID); err != nil {
		slog.Warn("call:join not found", "socket_id", socketID, "user_id", userID, "call_room_id", callRoomID, "error", err.Error())
		_ = h.dispatch.EmitLocal(ctx, socketID, response.Success(event.CallNotFound, call.CallRoomRef{CallRoomID: callRoomID}))
		return nil
	}

	// Ensure the media room exists (and get its RTP capabilities).
	// Failure aborts (→ INTERNAL_SERVER_ERROR via the recovery wrapper)
	// BEFORE the room join or the ack.
	createResp, err := h.media.CreateRoom(ctx, &mediapb.CreateRoomRequest{RoomId: callRoomID, DeviceId: session.DeviceID})
	if err != nil {
		return err
	}

	// Per-device ack: only the joining socket receives these RTP
	// capabilities (forwarded verbatim — the client parses the JSON).
	data := call.CallJoinAckData{
		CallRoomID:            callRoomID,
		RouterRtpCapabilities: createResp.GetRouterRtpCapabilities(),
	}
	if err := h.dispatch.EmitLocal(ctx, socketID, response.Success(event.CallJoinAck, data)); err != nil {
		return err
	}

	// Capabilities content is large + may carry crypto material — log
	// its size only, never the blob.
	slog.Info("call:join success", "socket_id", socketID, "user_id", userID, "call_room_id", callRoomID, "capabilities_size", len(data.RouterRtpCapabilities))
	return nil
}

// decode pulls the first event argument out of Socket.IO's variadic
// args and unmarshals it into the DTO. Supports JSON objects or
// JSON.stringify (string / []byte). Returns false on any decode
// failure so the caller surfaces a single structural BAD_REQUEST.
func decode(args []any) (call.JoinCallPayload, bool) {
	var p call.JoinCallPayload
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
