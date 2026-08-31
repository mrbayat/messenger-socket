// Package callsetpreferredlayers contains the Socket.IO event handler
// for the inbound CALL_SET_PREFERRED_LAYERS event — a participant
// caps/sets preferred spatial (and optional temporal) layer on an
// existing mediasoup consumer. The gateway is a thin forwarder to
// MediaService.SetConsumerPreferredLayers; it does not run mediasoup
// or adapt layers.
//
// The orchestration mirrors callconsume (single-socket ack, no room
// broadcast):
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
//  5. media.SetConsumerPreferredLayers (temporal_layer set only when
//     the client sent the field).
//
//  6. RPC error → return err (recovery → INTERNAL_SERVER_ERROR).
//
//  7. success == false → log, EmitInternalError, return nil.
//
//  8. EmitLocal ack to this socket only.
package callsetpreferredlayers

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

// Handler implements handler.Registrar for CALL_SET_PREFERRED_LAYERS.
type Handler struct {
	validator call.SetPreferredLayersValidator
	sessions  socketsession.SocketSessionStore
	callState call.CallStateStore
	media     port.MediaClient
	dispatch  dispatcher.Dispatcher
	errors    domainsocketio.SocketErrorResponder
}

// NewHandler wires the handler from its dependencies.
func NewHandler(
	validator call.SetPreferredLayersValidator,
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
func (Handler) Event() string { return event.CallSetPreferredLayers }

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
	consumerID := strings.TrimSpace(payload.ConsumerID)

	if _, err := h.callState.RequireCallMember(ctx, callRoomID, session.DeviceID); err != nil {
		slog.Warn("call:set:preferred:layers not found",
			"socket_id", socketID, "user_id", userID, "call_room_id", callRoomID,
			"consumer_id", consumerID, "error", err.Error())
		_ = h.dispatch.EmitLocal(ctx, socketID, response.Success(event.CallNotFound, call.CallRoomRef{CallRoomID: callRoomID}))
		return nil
	}

	req := &mediapb.SetConsumerPreferredLayersRequest{
		RoomId:       callRoomID,
		DeviceId:     session.DeviceID,
		ConsumerId:   consumerID,
		SpatialLayer: *payload.SpatialLayer,
	}
	if payload.TemporalLayer != nil {
		v := *payload.TemporalLayer
		req.TemporalLayer = &v
	}

	resp, err := h.media.SetConsumerPreferredLayers(ctx, req)
	if err != nil {
		return err
	}

	if !resp.GetSuccess() {
		slog.Warn("call:set:preferred:layers: media returned success=false",
			"socket_id", socketID, "user_id", userID, "call_room_id", callRoomID,
			"consumer_id", consumerID)
		_ = h.errors.EmitInternalError(ctx, socketID)
		return nil
	}

	data := call.CallSetPreferredLayersAckData{
		Success:       resp.GetSuccess(),
		SpatialLayer:  resp.GetSpatialLayer(),
		TemporalLayer: resp.GetTemporalLayer(),
	}
	if err := h.dispatch.EmitLocal(ctx, socketID, response.Success(event.CallSetPreferredLayersAck, data)); err != nil {
		return err
	}

	slog.Info("call:set:preferred:layers success",
		"socket_id", socketID, "user_id", userID, "call_room_id", callRoomID,
		"consumer_id", consumerID, "spatial_layer", data.SpatialLayer)
	return nil
}

func decode(args []any) (call.SetPreferredLayersPayload, bool) {
	var p call.SetPreferredLayersPayload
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
