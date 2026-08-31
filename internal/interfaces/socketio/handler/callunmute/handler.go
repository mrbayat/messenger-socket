// Package callunmute contains the Socket.IO event handler for the
// inbound CALL_UNMUTE event — a participant unmutes a producer in the
// call. It is the exact mirror of CALL_MUTE and shares its contract: no
// ack to the unmuting socket, a CALL_UNMUTED fan-out to the other call
// members. The orchestration:
//
//  1. Decode → BAD_REQUEST on failure.
//
//  2. Resolve the authenticated session (the !ok branch returns nil
//     silently — the auth middleware already emitted ACCESS_DENIED).
//
//  3. Validate the payload (producerId + callRoomId) → BAD_REQUEST.
//
//  4. RequireCallMember — the call must exist AND this device must be a
//     recorded member. Every failure branch COLLAPSES to one
//     CALL_NOTFOUND response (same { callRoomId } data) so call
//     existence and participant identity cannot be probed.
//     As with CALL_MUTE the gateway does NOT enforce "only the
//     producer's publisher may unmute it" (that needs a producer→user
//     lookup); the media service may enforce stricter ownership
//     internally, and a rejection surfaces as success=false below.
//
//  5. Call the media service UnmuteProducer RPC, forwarding the room
//     id, the authenticated device, and the producer — the same three
//     fields CALL_MUTE sends.
//
//  6. Failure handling:
//     - UNEXPECTED: the RPC errors → return it (recovery wrapper →
//     INTERNAL_SERVER_ERROR).
//     - SUCCESS=FALSE: the RPC succeeded but reported failure (the
//     proto's bool-success anti-pattern). Log + emit
//     INTERNAL_SERVER_ERROR. A proto3 bool defaults to false, so a
//     zero/absent value is treated as failure too.
//
//  7. SUCCESS — nothing is emitted to the unmuting socket (it already
//     updated its own UI optimistically), then CALL_UNMUTED with
//     { callRoomId } is fanned out to the call members EXCLUDING the
//     unmuting device, via directed routing (RouteToDevice). A
//     per-target routing failure is logged and does NOT abort the
//     fan-out to the others; a failure to LIST the members aborts
//     before any fan-out.
//
// No Redis writes, no socket-room change, no status update.
package callunmute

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

// Handler implements handler.Registrar for the inbound CALL_UNMUTE
// event. Stateless beyond its injected dependencies:
//
//   - validator — structural payload validation (fail → BAD_REQUEST)
//   - sessions  — per-socket authenticated identity (caller OR callee)
//   - callState — Redis call-room read + membership assertion, then
//     ListCallMembers for the fan-out targets
//   - media     — media gRPC client (UnmuteProducer)
//   - dispatch  — call:notfound emit + CALL_UNMUTED directed fan-out
//   - errors    — centralised SocketErrorResponder
type Handler struct {
	validator call.UnmuteProducerValidator
	sessions  socketsession.SocketSessionStore
	callState call.CallStateStore
	media     port.MediaClient
	dispatch  dispatcher.Dispatcher
	errors    domainsocketio.SocketErrorResponder
}

// NewHandler wires the handler from its dependencies.
func NewHandler(
	validator call.UnmuteProducerValidator,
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
func (Handler) Event() string { return event.CallUnmute }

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
	producerID := strings.TrimSpace(payload.ProducerID)

	// The call room must exist AND this device must be a recorded call
	// member; any RequireCallMember failure emits the categorical
	// CALL_NOTFOUND.
	if _, err := h.callState.RequireCallMember(ctx, callRoomID, session.DeviceID); err != nil {
		slog.Warn("call:unmute not found", "socket_id", socketID, "user_id", userID, "call_room_id", callRoomID, "producer_id", producerID, "error", err.Error())
		_ = h.dispatch.EmitLocal(ctx, socketID, response.Success(event.CallNotFound, call.CallRoomRef{CallRoomID: callRoomID}))
		return nil
	}

	// Single gRPC call. An RPC error is UNEXPECTED → return it so the
	// recovery wrapper emits INTERNAL_SERVER_ERROR.
	resp, err := h.media.UnmuteProducer(ctx, &mediapb.UnmuteProducerRequest{
		RoomId:     callRoomID,
		DeviceId:   session.DeviceID,
		ProducerId: producerID,
	})
	if err != nil {
		return err
	}

	// success=false anomaly (proto bool-success anti-pattern): the RPC
	// succeeded but reported failure. A proto3 bool defaults to false,
	// so !GetSuccess() also covers an absent value. Emit a generic
	// INTERNAL_SERVER_ERROR; never forward the bool to the client.
	if !resp.GetSuccess() {
		slog.Warn("call:unmute: media returned success=false", "socket_id", socketID, "user_id", userID, "call_room_id", callRoomID, "producer_id", producerID)
		_ = h.errors.EmitInternalError(ctx, socketID)
		return nil
	}

	// SUCCESS — the unmuting socket gets no ack, but the other call
	// members are notified. Listing the members EXCLUDES the unmuting
	// session's deviceId (it already updated its own UI); a transport
	// error aborts (→ INTERNAL_SERVER_ERROR via the wrapper) before any
	// fan-out.
	members, err := h.callState.ListCallMembers(ctx, callRoomID, session.DeviceID)
	if err != nil {
		return err
	}

	// Fan out CALL_UNMUTED to the other call members via directed
	// routing. A per-target routing failure is logged and does NOT abort
	// the fan-out to the others.
	msg := response.Success(event.CallUnmuted, call.CallRoomRef{CallRoomID: callRoomID})
	for _, m := range members {
		if err := h.dispatch.RouteToDevice(ctx, m.UserID, m.DeviceID, msg); err != nil {
			slog.Warn("call:unmute: route CALL_UNMUTED to member failed; continuing",
				"socket_id", socketID,
				"call_room_id", callRoomID,
				"member_user_id", m.UserID,
				"member_device_id", m.DeviceID,
				"error", err.Error(),
			)
		}
	}

	slog.Info("call:unmute success", "socket_id", socketID, "user_id", userID, "call_room_id", callRoomID, "producer_id", producerID, "member_count", len(members))
	return nil
}

// decode pulls the first event argument out of Socket.IO's variadic
// args and unmarshals it into the DTO. Supports JSON objects or
// JSON.stringify (string / []byte). Returns false on any decode
// failure so the caller surfaces a single structural BAD_REQUEST.
func decode(args []any) (call.UnmuteProducerPayload, bool) {
	var p call.UnmuteProducerPayload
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
