// Package callconnectwebrtc contains the Socket.IO event handler for
// the inbound CALL_CONNECT_WEBRTC event — the second WebRTC handshake
// step. After CALL_CREATE_WEBRTC, the client generates its DTLS
// parameters locally and returns them here. The orchestration:
//
//  1. Decode → BAD_REQUEST on failure.
//
//  2. Resolve the authenticated session (the !ok branch returns nil
//     silently — the auth middleware already emitted ACCESS_DENIED).
//
//  3. Validate the payload (transportId + callRoomId + dtlsParameters)
//     → BAD_REQUEST.
//
//  4. Fetch the call state. Two access-failure branches COLLAPSE to
//     one CALL_NOTFOUND response (same { callRoomId } data):
//     A. the call is missing, OR
//     B. the user is NEITHER the caller NOR the callee.
//     Broader ownership (caller OR callee), same as CALL_JOIN /
//     CALL_CREATE_WEBRTC: both participants connect their transports.
//
//  5. Call the media service ConnectWebRtcTransport RPC, mapping the
//     DTO's callRoomId to the proto's room_id field and forwarding the
//     opaque dtlsParameters verbatim. An RPC error is UNEXPECTED →
//     return it so WithErrorRecovery emits INTERNAL_SERVER_ERROR.
//
//  6. Forward the response's `connected` boolean verbatim to the
//     requesting socket via CALL_CONNECT_WEBRTC_ACK. A false value is
//     passed through, NOT translated to an error — the proto's bool
//     result is ambiguous (a known anti-pattern); the client decides
//     how to handle a false. There is no id-presence check here: the
//     response carries only a bool, always present.
//
// This handler does NOT touch Redis members, the Socket.IO room, or
// call status — those are owned by earlier phases. The ack goes to the
// requesting socket ONLY (a transport connection is per-device). The
// dtlsParameters carry DTLS crypto material and are NEVER logged.
package callconnectwebrtc

import (
	"context"
	"encoding/json"
	"log/slog"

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

// Handler implements handler.Registrar for the inbound
// CALL_CONNECT_WEBRTC event. Stateless beyond its injected
// dependencies:
//
//   - validator — structural payload validation (fail → BAD_REQUEST)
//   - sessions  — per-socket authenticated identity (caller OR callee)
//   - callState — Redis call-room read (GetCall)
//   - media     — media gRPC client (ConnectWebRtcTransport)
//   - emit      — single-socket (ack / notfound) emit
//   - errors    — centralised SocketErrorResponder
type Handler struct {
	validator call.ConnectWebRtcValidator
	sessions  socketsession.SocketSessionStore
	callState call.CallStateStore
	media     port.MediaClient
	dispatch  dispatcher.Dispatcher
	errors    domainsocketio.SocketErrorResponder
}

// NewHandler wires the handler from its dependencies.
func NewHandler(
	validator call.ConnectWebRtcValidator,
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

// Event returns the event-name constant this handler binds to.
func (Handler) Event() string { return event.CallConnectWebRtc }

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
	callRoomID := payload.CallRoomID

	// The call room must exist AND this device must be a recorded call
	// member; any RequireCallMember failure emits the categorical
	// CALL_NOTFOUND.
	if _, err := h.callState.RequireCallMember(ctx, callRoomID, session.DeviceID); err != nil {
		slog.Warn("call:connect:webrtc not found", "socket_id", socketID, "user_id", userID, "call_room_id", callRoomID, "transport_id", payload.TransportID, "error", err.Error())
		_ = h.dispatch.EmitLocal(ctx, socketID, response.Success(event.CallNotFound, call.CallRoomRef{CallRoomID: callRoomID}))
		return nil
	}

	// Single gRPC call. Map the DTO's callRoomId to the proto's room_id
	// and the session's deviceId to device_id; forward dtlsParameters
	// opaquely. An RPC error is UNEXPECTED → return it so the recovery
	// wrapper emits INTERNAL_SERVER_ERROR.
	resp, err := h.media.ConnectWebRtcTransport(ctx, &mediapb.ConnectWebRtcTransportRequest{
		RoomId:         callRoomID,
		DeviceId:       session.DeviceID,
		TransportId:    payload.TransportID,
		DtlsParameters: payload.DtlsParameters,
	})
	if err != nil {
		return err
	}

	// Forward `connected` verbatim — a false value is NOT translated to
	// an error (the proto's bool result is ambiguous; the client
	// decides).
	data := call.CallConnectWebRtcAckData{Connected: resp.GetConnected()}
	if err := h.dispatch.EmitLocal(ctx, socketID, response.Success(event.CallConnectWebRtcAck, data)); err != nil {
		return err
	}

	slog.Info("call:connect:webrtc done", "socket_id", socketID, "user_id", userID, "call_room_id", callRoomID, "transport_id", payload.TransportID, "connected", resp.GetConnected())
	return nil
}

// decode pulls the first event argument out of Socket.IO's variadic
// args and unmarshals it into the DTO. Supports JSON objects or
// JSON.stringify (string / []byte). Returns false on any decode
// failure so the caller surfaces a single structural BAD_REQUEST.
func decode(args []any) (call.ConnectWebRtcPayload, bool) {
	var p call.ConnectWebRtcPayload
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
