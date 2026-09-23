// Package callmutetoggle contains the Socket.IO event handler for the
// inbound CALL_MUTE_TOGGLE event — a participant mutes OR unmutes a
// producer in one shot, selected by the inbound `muted` flag and
// optional `kind` (audio | video; omitted/empty → audio). The
// requesting socket is acked with CALL_MUTE_TOGGLE_ACK { callRoomId,
// muted }; other call members are notified with CALL_MUTED or
// CALL_UNMUTED including kind. The orchestration:
//
//  1. Decode → BAD_REQUEST on failure.
//
//  2. Resolve the authenticated session (the !ok branch returns nil
//     silently — the auth middleware already emitted ACCESS_DENIED).
//
//  3. Validate the payload (producerId + callRoomId + muted + kind?) →
//     BAD_REQUEST. muted must be present (true or false). kind empty
//     is allowed; anything other than audio/video is rejected.
//
//  4. RequireCallMember — missing call / non-member → CALL_NOTFOUND.
//
//  5. Call MuteProducer (muted=true) or UnmuteProducer (muted=false)
//     with the resolved kind.
//
//  6. Failure handling:
//     - media NOT_FOUND (no producer of that kind) → CALL_NOTFOUND,
//     same as the membership miss on this path (not ISE).
//     - other RPC error → return it (recovery wrapper →
//     INTERNAL_SERVER_ERROR).
//     - success=false → log + EmitInternalError.
//
//  7. SUCCESS — emit CALL_MUTE_TOGGLE_ACK to the requesting socket,
//     then fan out CALL_MUTED / CALL_UNMUTED to other members
//     (requesting device excluded) via RouteToDevice.
package callmutetoggle

import (
	"context"
	"encoding/json"
	"errors"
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

// Handler implements handler.Registrar for CALL_MUTE_TOGGLE.
type Handler struct {
	validator call.MuteToggleValidator
	sessions  socketsession.SocketSessionStore
	callState call.CallStateStore
	media     port.MediaClient
	dispatch  dispatcher.Dispatcher
	errors    domainsocketio.SocketErrorResponder
}

// NewHandler wires the handler from its dependencies.
func NewHandler(
	validator call.MuteToggleValidator,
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
func (Handler) Event() string { return event.CallMuteToggle }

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
	producerID := strings.TrimSpace(payload.ProducerID)
	muted := *payload.Muted
	kind := payload.ResolvedKind()

	if _, err := h.callState.RequireCallMember(ctx, callRoomID, session.DeviceID); err != nil {
		slog.Warn("call:mute:toggle not found",
			"socket_id", socketID, "user_id", userID, "call_room_id", callRoomID,
			"producer_id", producerID, "muted", muted, "kind", string(kind), "error", err.Error())
		_ = h.dispatch.EmitLocal(ctx, socketID, response.Success(event.CallNotFound, call.CallRoomRef{CallRoomID: callRoomID}))
		return nil
	}

	okMedia, err := h.toggleProducer(ctx, callRoomID, session.DeviceID, producerID, string(kind), muted)
	if err != nil {
		if errors.Is(err, port.ErrGRPCNotFound) {
			slog.Warn("call:mute:toggle media not found",
				"socket_id", socketID, "user_id", userID, "call_room_id", callRoomID,
				"producer_id", producerID, "muted", muted, "kind", string(kind), "error", err.Error())
			_ = h.dispatch.EmitLocal(ctx, socketID, response.Success(event.CallNotFound, call.CallRoomRef{CallRoomID: callRoomID}))
			return nil
		}
		return err
	}
	if !okMedia {
		slog.Warn("call:mute:toggle: media returned success=false",
			"socket_id", socketID, "user_id", userID, "call_room_id", callRoomID,
			"producer_id", producerID, "muted", muted, "kind", string(kind))
		_ = h.errors.EmitInternalError(ctx, socketID)
		return nil
	}

	h.dispatch.EmitLocal(ctx, socketID, response.Success(event.CallMuteToggleAck, call.MuteToggleAckData{
		CallRoomID: callRoomID,
		Muted:      muted,
	}))

	members, err := h.callState.ListCallMembers(ctx, callRoomID, session.DeviceID)
	if err != nil {
		return err
	}

	notifyEvent := event.CallMuted
	if !muted {
		notifyEvent = event.CallUnmuted
	}
	msg := response.Success(notifyEvent, call.MuteNotifyData{
		CallRoomID: callRoomID,
		DeviceID:   session.DeviceID,
		Kind:       kind,
	})
	for _, m := range members {
		if err := h.dispatch.RouteToDevice(ctx, m.UserID, m.DeviceID, msg); err != nil {
			slog.Warn("call:mute:toggle: route notify to member failed; continuing",
				"socket_id", socketID,
				"call_room_id", callRoomID,
				"notify_event", notifyEvent,
				"member_user_id", m.UserID,
				"member_device_id", m.DeviceID,
				"error", err.Error(),
			)
		}
	}

	slog.Info("call:mute:toggle success",
		"socket_id", socketID, "user_id", userID, "call_room_id", callRoomID,
		"producer_id", producerID, "muted", muted, "kind", string(kind), "member_count", len(members))
	return nil
}

func (h *Handler) toggleProducer(ctx context.Context, roomID, deviceID, producerID, kind string, muted bool) (bool, error) {
	if muted {
		resp, err := h.media.MuteProducer(ctx, &mediapb.MuteProducerRequest{
			RoomId:     roomID,
			DeviceId:   deviceID,
			ProducerId: producerID,
			Kind:       kind,
		})
		if err != nil {
			return false, err
		}
		return resp.GetSuccess(), nil
	}
	resp, err := h.media.UnmuteProducer(ctx, &mediapb.UnmuteProducerRequest{
		RoomId:     roomID,
		DeviceId:   deviceID,
		ProducerId: producerID,
		Kind:       kind,
	})
	if err != nil {
		return false, err
	}
	return resp.GetSuccess(), nil
}

func decode(args []any) (call.MuteTogglePayload, bool) {
	var p call.MuteTogglePayload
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
