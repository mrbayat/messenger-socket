// Package calljoinwithwebrtc contains the Socket.IO event handler for
// the inbound CALL_JOIN_WITH_WEBRTC event — a participant (caller OR
// callee) joins the media room AND obtains both send and recv WebRTC
// transports in one round-trip. Additive: CALL_JOIN and
// CALL_CREATE_WEBRTC stay registered for older clients.
//
// Orchestration:
//
//  1. Decode → BAD_REQUEST on failure.
//
//  2. Resolve the authenticated session. The auth middleware already
//     emitted ACCESS_DENIED on a miss; the defensive !ok branch
//     returns nil silently (no double-emit).
//
//  3. Validate the payload → BAD_REQUEST on failure.
//
//  4. RequireCall. A miss emits CALL_NOTFOUND { callRoomId } — same
//     guard as CALL_JOIN (not RequireCallMember).
//
//  5. media.CreateRoom — MUST complete first (creates the mediasoup
//     Router). A gRPC error returns non-nil → INTERNAL_SERVER_ERROR.
//     No cleanup: nothing extra was allocated beyond an idempotent
//     room/peer that CreateRoom already owns.
//
//  6. CreateWebRtcTransport(send) and CreateWebRtcTransport(recv)
//     concurrently via errgroup. Either RPC error or empty transport
//     id fails the group. On failure: LeaveRoom (cascades all peer
//     resources) then return the error → INTERNAL_SERVER_ERROR.
//
//  7. GetProducers — optional. Failure is logged and the ack still
//     goes out with existingProducers=[]. Never fails the event.
//
//  8. Emit CALL_JOIN_WITH_WEBRTC_ACK to the joining socket only.
//
// Handler-recovery contract: handle() returns nil for ALL handled
// outcomes (success, decode/validation rejection, not-found). Non-nil
// is reserved for unexpected I/O (gRPC / emit) which WithErrorRecovery
// translates into INTERNAL_SERVER_ERROR.
package calljoinwithwebrtc

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"strings"
	"time"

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

// Handler implements handler.Registrar for the inbound
// CALL_JOIN_WITH_WEBRTC event. Stateless beyond its injected
// dependencies.
type Handler struct {
	validator call.JoinWithWebRTCValidator
	sessions  socketsession.SocketSessionStore
	callState call.CallStateStore
	media     port.MediaClient
	dispatch  dispatcher.Dispatcher
	errors    domainsocketio.SocketErrorResponder
}

// NewHandler wires the handler from its dependencies.
func NewHandler(
	validator call.JoinWithWebRTCValidator,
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
func (Handler) Event() string { return event.CallJoinWithWebRTC }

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

func (h *Handler) handle(ctx context.Context, socketID string, args []any) error {
	started := time.Now()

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
		_ = err
		_ = h.errors.EmitBadRequest(ctx, socketID)
		return nil
	}
	callRoomID := strings.TrimSpace(payload.CallRoomID)

	if _, err := h.callState.RequireCall(ctx, callRoomID); err != nil {
		slog.Warn("call:join:with-webrtc not found", "socket_id", socketID, "user_id", userID, "call_room_id", callRoomID, "error", err.Error())
		_ = h.dispatch.EmitLocal(ctx, socketID, response.Success(event.CallNotFound, call.CallRoomRef{CallRoomID: callRoomID}))
		return nil
	}

	slog.Info("call:join:with-webrtc started", "socket_id", socketID, "user_id", userID, "call_room_id", callRoomID, "device_id", session.DeviceID)

	createResp, err := h.media.CreateRoom(ctx, &mediapb.CreateRoomRequest{RoomId: callRoomID, DeviceId: session.DeviceID})
	if err != nil {
		slog.Error("call:join:with-webrtc failed", "socket_id", socketID, "call_room_id", callRoomID, "step", "create_room", "error", err)
		return err
	}
	slog.Debug("call:join:with-webrtc join completed", "call_room_id", callRoomID)

	var (
		sendTransport *mediapb.CreateWebRtcTransportResponse
		recvTransport *mediapb.CreateWebRtcTransportResponse
	)
	transportStart := time.Now()
	g, gctx := errgroup.WithContext(ctx)
	g.Go(func() error {
		resp, tErr := h.media.CreateWebRtcTransport(gctx, &mediapb.CreateWebRtcTransportRequest{
			RoomId:    callRoomID,
			DeviceId:  session.DeviceID,
			Direction: string(call.CallDirectionSend),
		})
		if tErr != nil {
			return fmt.Errorf("send transport: %w", tErr)
		}
		if resp.GetId() == "" {
			return fmt.Errorf("send transport: empty id")
		}
		sendTransport = resp
		return nil
	})
	g.Go(func() error {
		resp, tErr := h.media.CreateWebRtcTransport(gctx, &mediapb.CreateWebRtcTransportRequest{
			RoomId:    callRoomID,
			DeviceId:  session.DeviceID,
			Direction: string(call.CallDirectionRecv),
		})
		if tErr != nil {
			return fmt.Errorf("recv transport: %w", tErr)
		}
		if resp.GetId() == "" {
			return fmt.Errorf("recv transport: empty id")
		}
		recvTransport = resp
		return nil
	})
	if err := g.Wait(); err != nil {
		slog.Error("call:join:with-webrtc failed", "socket_id", socketID, "call_room_id", callRoomID, "step", "transport_creation", "error", err)
		h.cleanupAfterFailure(ctx, callRoomID, session.DeviceID, err)
		return err
	}
	slog.Info("call:join:with-webrtc transports created", "call_room_id", callRoomID, "duration_ms", time.Since(transportStart).Milliseconds())

	existingProducers := make([]call.CallProducerInfo, 0)
	producersResp, pErr := h.media.GetProducers(ctx, &mediapb.GetProducersRequest{
		RoomId:   callRoomID,
		DeviceId: session.DeviceID,
	})
	if pErr != nil {
		slog.Warn("call:join:with-webrtc failed to get existing producers", "call_room_id", callRoomID, "error", pErr)
	} else {
		src := producersResp.GetProducers()
		existingProducers = make([]call.CallProducerInfo, 0, len(src))
		for _, p := range src {
			existingProducers = append(existingProducers, call.CallProducerInfo{
				ProducerID: p.GetProducerId(),
				PeerID:     p.GetPeerId(),
				Kind:       call.MediaKind(p.GetKind()),
			})
		}
	}

	data := call.JoinWithWebRTCAckData{
		CallRoomID:            callRoomID,
		RouterRtpCapabilities: createResp.GetRouterRtpCapabilities(),
		SendTransport:         transportInfo(sendTransport),
		RecvTransport:         transportInfo(recvTransport),
		ExistingProducers:     existingProducers,
	}
	if err := h.dispatch.EmitLocal(ctx, socketID, response.Success(event.CallJoinWithWebRTCAck, data)); err != nil {
		return err
	}

	slog.Info("call:join:with-webrtc completed",
		"socket_id", socketID,
		"user_id", userID,
		"call_room_id", callRoomID,
		"device_id", session.DeviceID,
		"duration_ms", time.Since(started).Milliseconds(),
		"has_existing_producers", len(existingProducers) > 0,
		"capabilities_size", len(data.RouterRtpCapabilities),
	)
	return nil
}

func transportInfo(resp *mediapb.CreateWebRtcTransportResponse) call.CallWebRtcTransportInfo {
	return call.CallWebRtcTransportInfo{
		ID:             resp.GetId(),
		IceParameters:  resp.GetIceParameters(),
		IceCandidates:  resp.GetIceCandidates(),
		DtlsParameters: resp.GetDtlsParameters(),
	}
}

// cleanupAfterFailure drops the peer via LeaveRoom so any transports
// created before the failure are cascaded away. LeaveRoom is
// idempotent; a cleanup error is logged and swallowed.
func (h *Handler) cleanupAfterFailure(ctx context.Context, roomID, deviceID string, originalErr error) {
	_, leaveErr := h.media.LeaveRoom(ctx, &mediapb.LeaveRoomRequest{
		RoomId:   roomID,
		DeviceId: deviceID,
	})
	if leaveErr != nil {
		slog.Error("cleanup after call:join:with-webrtc failure",
			"call_room_id", roomID,
			"device_id", deviceID,
			"original_error", originalErr,
			"cleanup_error", leaveErr,
		)
	}
}

func decode(args []any) (call.JoinWithWebRTCPayload, bool) {
	var p call.JoinWithWebRTCPayload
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
