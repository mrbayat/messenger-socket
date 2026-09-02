// Package callrestartice contains the Socket.IO event handler for the
// inbound CALL_RESTART_ICE event — a short ICE disconnect while the
// RTCPeerConnection is still alive. The gateway forwards RestartIce to
// the media service for one existing transport. It does not LeaveRoom,
// create a transport, or write Redis.
//
// Distinct from CALL_RECONNECTED (long drop / dead PC): that path
// LeaveRoom's and the client re-runs join-with-webrtc.
//
// Orchestration:
//
//  1. Decode → BAD_REQUEST on failure.
//
//  2. Resolve the authenticated session (!ok → nil; auth middleware
//     already emitted ACCESS_DENIED).
//
//  3. Validate → BAD_REQUEST. Error text is server-only.
//
//  4. RequireCallMember → CALL_NOTFOUND { callRoomId } on failure.
//
//  5. media.RestartIce(roomId, deviceId, transportId).
//
//  6. gRPC transport / unavailable / other unexpected errors → return
//     err (recovery → INTERNAL_SERVER_ERROR; client may retry).
//
//  7. media NOT_FOUND / FAILED_PRECONDITION / INVALID_ARGUMENT → ack
//     { success: false, callRoomId, transportId }. Not an error
//     envelope — the client should full-rejoin
//     (call:reconnected → call:join:with-webrtc).
//
//  8. Success → EmitLocal CALL_RESTART_ICE_ACK with iceParameters
//     (opaque; never logged). No fan-out.
package callrestartice

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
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

// Handler implements handler.Registrar for CALL_RESTART_ICE.
type Handler struct {
	validator call.RestartIceValidator
	sessions  socketsession.SocketSessionStore
	callState call.CallStateStore
	media     port.MediaClient
	dispatch  dispatcher.Dispatcher
	errors    domainsocketio.SocketErrorResponder
}

// NewHandler wires the handler from its dependencies.
func NewHandler(
	validator call.RestartIceValidator,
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
func (Handler) Event() string { return event.CallRestartIce }

// Bind installs the listener on s, wrapped by WithErrorRecovery.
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

func (h *Handler) handle(ctx context.Context, socketID string, args []any) error {
	payload, decodeOK := decode(args)
	if !decodeOK {
		_ = h.errors.EmitBadRequest(ctx, socketID)
		return nil
	}
	fmt.Println("callrestartice >>>>>>")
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
	transportID := strings.TrimSpace(payload.TransportID)

	if _, err := h.callState.RequireCallMember(ctx, callRoomID, session.DeviceID); err != nil {
		slog.Warn("call:restart:ice not found",
			"socket_id", socketID, "user_id", userID, "call_room_id", callRoomID,
			"transport_id", transportID, "error", err.Error())
		_ = h.dispatch.EmitLocal(ctx, socketID, response.Success(event.CallNotFound, call.CallRoomRef{CallRoomID: callRoomID}))
		return nil
	}

	resp, err := h.media.RestartIce(ctx, &mediapb.RestartIceRequest{
		RoomId:      callRoomID,
		DeviceId:    session.DeviceID,
		TransportId: transportID,
	})
	if err != nil {
		if isRestartIceGone(err) {
			slog.Info("call:restart:ice media signalled transport gone",
				"socket_id", socketID, "user_id", userID, "call_room_id", callRoomID,
				"transport_id", transportID, "error", err.Error())
			_ = h.dispatch.EmitLocal(ctx, socketID, response.Success(event.CallRestartIceAck, call.RestartIceAckData{
				Success:     false,
				CallRoomID:  callRoomID,
				TransportID: transportID,
			}))
			return nil
		}
		return err
	}

	if err := h.dispatch.EmitLocal(ctx, socketID, response.Success(event.CallRestartIceAck, call.RestartIceAckData{
		Success:       true,
		CallRoomID:    callRoomID,
		TransportID:   transportID,
		IceParameters: resp.GetIceParameters(),
	})); err != nil {
		return err
	}

	slog.Info("call:restart:ice success",
		"socket_id", socketID, "user_id", userID, "call_room_id", callRoomID,
		"transport_id", transportID)
	return nil
}

// isRestartIceGone reports media-side "this transport/peer is not
// restartable" — the client should full-rejoin, not retry ICE.
func isRestartIceGone(err error) bool {
	return errors.Is(err, port.ErrGRPCNotFound) ||
		errors.Is(err, port.ErrGRPCFailedPrecondition) ||
		errors.Is(err, port.ErrGRPCInvalidArgument)
}

func decode(args []any) (call.RestartIcePayload, bool) {
	var p call.RestartIcePayload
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
