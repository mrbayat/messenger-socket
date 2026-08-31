// Package callcreatewebrtc contains the Socket.IO event handler for
// the inbound CALL_CREATE_WEBRTC event — a participant (caller OR
// callee) requests a WebRTC transport (send or recv) from the media
// service, AFTER having joined the room (CALL_JOIN). The orchestration:
//
//  1. Decode → BAD_REQUEST on failure.
//
//  2. Resolve the authenticated session (the !ok branch returns nil
//     silently — the auth middleware already emitted ACCESS_DENIED).
//
//  3. Validate the payload (callRoomId + direction enum) → BAD_REQUEST.
//
//  4. Fetch the call state. Two access-failure branches COLLAPSE to
//     one CALL_NOTFOUND response (same { callRoomId } data):
//     A. the call is missing, OR
//     B. the user is NEITHER the caller NOR the callee.
//     Broader ownership than reject/accept (callee-only), same as
//     CALL_JOIN: both participants create transports.
//
//  5. Call the media service CreateWebRtcTransport RPC, mapping the
//     DTO's callRoomId to the proto's room_id field.
//
//  6. Two distinct INTERNAL_SERVER_ERROR paths:
//     - KNOWN ANOMALY: the RPC succeeded but returned an empty
//     transport id. Emit INTERNAL_SERVER_ERROR + WARN log + return
//     nil (handled outcome).
//     - UNEXPECTED: the RPC (or any other call) errors. Return the
//     error so WithErrorRecovery emits INTERNAL_SERVER_ERROR and
//     logs it. Distinct log signature from the anomaly above.
//
//  7. Forward the full transport response verbatim to the requesting
//     socket via CALL_CREATE_WEBRTC_ACK. The ice/dtls fields are opaque
//     JSON strings — NOT parsed server-side; the client parses them.
//
// This handler does NOT touch Redis members, does NOT join the
// Socket.IO room, and does NOT change call status — those are owned by
// CALL_JOIN / CALL_ACCEPT. The ack goes to the requesting socket ONLY
// (a transport is per-device; broadcasting it would leak this device's
// transport to other participants).
package callcreatewebrtc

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

// Handler implements handler.Registrar for the inbound
// CALL_CREATE_WEBRTC event. Stateless beyond its injected
// dependencies:
//
//   - validator — structural payload validation (fail → BAD_REQUEST)
//   - sessions  — per-socket authenticated identity (caller OR callee)
//   - callState — Redis call-room read (GetCall)
//   - media     — media gRPC client (CreateWebRtcTransport)
//   - emit      — single-socket (ack / notfound) emit
//   - errors    — centralised SocketErrorResponder
type Handler struct {
	validator call.CreateWebRtcValidator
	sessions  socketsession.SocketSessionStore
	callState call.CallStateStore
	media     port.MediaClient
	dispatch  dispatcher.Dispatcher
	errors    domainsocketio.SocketErrorResponder
}

// NewHandler wires the handler from its dependencies.
func NewHandler(
	validator call.CreateWebRtcValidator,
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
func (Handler) Event() string { return event.CallCreateWebRtc }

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

	// The call room must exist AND this device must be a recorded call
	// member; any RequireCallMember failure emits the categorical
	// CALL_NOTFOUND.
	if _, err := h.callState.RequireCallMember(ctx, callRoomID, session.DeviceID); err != nil {
		slog.Warn("call:create:webrtc not found", "socket_id", socketID, "user_id", userID, "call_room_id", callRoomID, "error", err.Error())
		_ = h.dispatch.EmitLocal(ctx, socketID, response.Success(event.CallNotFound, call.CallRoomRef{CallRoomID: callRoomID}))
		return nil
	}

	// Single gRPC call. Map the DTO's callRoomId to the proto's room_id
	// and the session's deviceId to device_id. An RPC error is
	// UNEXPECTED → return it so the recovery wrapper emits
	// INTERNAL_SERVER_ERROR (distinct log signature from the empty-id
	// anomaly below).
	resp, err := h.media.CreateWebRtcTransport(ctx, &mediapb.CreateWebRtcTransportRequest{
		RoomId:    callRoomID,
		DeviceId:  session.DeviceID,
		Direction: string(payload.Direction),
	})
	if err != nil {
		return err
	}

	// KNOWN ANOMALY: the RPC succeeded but returned no transport id.
	// Handle explicitly (emit + return nil) so it is distinguishable in
	// logs from an RPC transport error.
	if resp.GetId() == "" {
		slog.Warn("call:create:webrtc: media returned empty transport id", "socket_id", socketID, "user_id", userID, "call_room_id", callRoomID, "direction", string(payload.Direction))
		_ = h.errors.EmitInternalError(ctx, socketID)
		return nil
	}

	// Forward the transport response verbatim to the requesting socket
	// only. ice/dtls are opaque JSON the client parses — never logged.
	data := call.CallCreateWebRtcAckData{
		ID:             resp.GetId(),
		Direction:      resp.GetDirection(),
		IceParameters:  resp.GetIceParameters(),
		IceCandidates:  resp.GetIceCandidates(),
		DtlsParameters: resp.GetDtlsParameters(),
	}
	if err := h.dispatch.EmitLocal(ctx, socketID, response.Success(event.CallCreateWebRtcAck, data)); err != nil {
		return err
	}

	slog.Info("call:create:webrtc success", "socket_id", socketID, "user_id", userID, "call_room_id", callRoomID, "direction", string(payload.Direction), "transport_id", resp.GetId())
	return nil
}

// decode pulls the first event argument out of Socket.IO's variadic
// args and unmarshals it into the DTO. Supports JSON objects or
// JSON.stringify (string / []byte). Returns false on any decode
// failure so the caller surfaces a single structural BAD_REQUEST.
func decode(args []any) (call.CreateWebRtcPayload, bool) {
	var p call.CreateWebRtcPayload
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
