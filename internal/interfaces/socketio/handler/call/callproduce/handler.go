// Package callproduce contains the Socket.IO event handler for the
// inbound CALL_PRODUCE event — a participant publishes a media stream
// (audio or video) via the mediasoup SFU. The orchestration:
//
//  1. Decode → BAD_REQUEST on failure.
//
//  2. Resolve the authenticated session (the !ok branch returns nil
//     silently — the auth middleware already emitted ACCESS_DENIED).
//
//  3. Validate the payload (transportId + callRoomId + kind enum +
//     rtpParameters) → BAD_REQUEST.
//
//  4. Fetch the call state. Two access-failure branches COLLAPSE to
//     one CALL_NOTFOUND response (same { callRoomId } data):
//     A. the call is missing, OR
//     B. the user is NEITHER the caller NOR the callee.
//     Broader ownership (caller OR callee): both participants produce.
//
//  5. Call the media service Produce RPC, mapping the DTO's callRoomId
//     to the proto's room_id field and forwarding the opaque
//     rtpParameters verbatim.
//
//  6. THREE failure paths, all emitting a generic INTERNAL_SERVER_ERROR
//     with distinct server-side logs:
//     - UNEXPECTED: the RPC errors → return it (recovery wrapper).
//     - ERROR FIELD: the RPC succeeded but populated response.error
//     (a known proto anti-pattern). Log the error value
//     server-side; emit generic INTERNAL_SERVER_ERROR; return nil.
//     - MISSING ID: the RPC succeeded but producer_id is empty.
//     Emit + return nil. Distinct log from the error-field path.
//
//  7. DUAL EMIT (order matters):
//     a. CALL_PRODUCE_ACK → the producing socket ONLY, with the
//     producerId. Emitted FIRST so the publisher has confirmation
//     before others can consume.
//     b. CALL_NEW_PRODUCER → fanned out to the other call members via
//     directed routing (RouteToDevice per member), EXCLUDING the
//     producer's own device (it already got the ack). Other
//     participants use { producerId, kind } to CALL_CONSUME.
//
// rtpParameters carry SRTP/crypto material and are NEVER logged.
package callproduce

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

// Handler implements handler.Registrar for the inbound CALL_PRODUCE
// event. Stateless beyond its injected dependencies:
//
//   - validator — structural payload validation (fail → BAD_REQUEST)
//   - sessions  — per-socket authenticated identity (caller OR callee)
//   - callState — Redis call-room read (GetCall)
//   - media     — media gRPC client (Produce)
//   - emit      — single-socket ack + room broadcast (except sender)
//   - errors    — centralised SocketErrorResponder
type Handler struct {
	validator call.ProduceValidator
	sessions  socketsession.SocketSessionStore
	callState call.CallStateStore
	media     port.MediaClient
	emit      port.Emitter
	dispatch  dispatcher.Dispatcher
	errors    domainsocketio.SocketErrorResponder
}

// NewHandler wires the handler from its dependencies.
func NewHandler(
	validator call.ProduceValidator,
	sessions socketsession.SocketSessionStore,
	callState call.CallStateStore,
	media port.MediaClient,
	emit port.Emitter,
	dispatch dispatcher.Dispatcher,
	errors domainsocketio.SocketErrorResponder,
) *Handler {
	return &Handler{
		validator: validator,
		sessions:  sessions,
		callState: callState,
		media:     media,
		emit:      emit,
		dispatch:  dispatch,
		errors:    errors,
	}
}

// Event returns the event-name constant this handler binds to.
func (Handler) Event() string { return event.CallProduce }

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
	transportID := strings.TrimSpace(payload.TransportID)

	// The call room must exist AND this device must be a recorded call
	// member; any RequireCallMember failure emits the categorical
	// CALL_NOTFOUND.
	if _, err := h.callState.RequireCallMember(ctx, callRoomID, session.DeviceID); err != nil {
		slog.Warn("call:produce not found", "socket_id", socketID, "user_id", userID, "call_room_id", callRoomID, "transport_id", transportID, "error", err.Error())
		_ = h.dispatch.EmitLocal(ctx, socketID, response.Success(event.CallNotFound, call.CallRoomRef{CallRoomID: callRoomID}))
		return nil
	}

	// Single gRPC call. Map the DTO's callRoomId to the proto's room_id
	// and the session's deviceId to device_id; forward rtpParameters
	// opaquely. An RPC error is UNEXPECTED → return it so the recovery
	// wrapper emits INTERNAL_SERVER_ERROR.
	resp, err := h.media.Produce(ctx, &mediapb.ProduceRequest{
		RoomId:        callRoomID,
		DeviceId:      session.DeviceID,
		TransportId:   transportID,
		Kind:          string(payload.Kind),
		RtpParameters: payload.RtpParameters,
	})
	if err != nil {
		return err
	}

	// ERROR-FIELD anomaly (proto anti-pattern): the RPC succeeded but
	// reported a failure reason. Log the reason server-side; the client
	// gets only a generic INTERNAL_SERVER_ERROR.
	if grpcErr := resp.GetError(); grpcErr != "" {
		slog.Warn("call:produce: media returned error field", "socket_id", socketID, "user_id", userID, "call_room_id", callRoomID, "transport_id", transportID, "kind", string(payload.Kind), "grpc_response_error", grpcErr)
		_ = h.errors.EmitInternalError(ctx, socketID)
		return nil
	}
	// MISSING-ID anomaly: distinct log from the error-field path.
	if resp.GetProducerId() == "" {
		slog.Warn("call:produce: media returned empty producer id", "socket_id", socketID, "user_id", userID, "call_room_id", callRoomID, "transport_id", transportID, "kind", string(payload.Kind))
		_ = h.errors.EmitInternalError(ctx, socketID)
		return nil
	}
	producerID := resp.GetProducerId()

	// DUAL EMIT — ack to the producer FIRST (so it has confirmation
	// before anyone consumes), then broadcast to the rest of the room.
	if err := h.dispatch.EmitLocal(ctx, socketID, response.Success(event.CallProduceAck, call.CallProduceAckData{
		ProducerID: producerID,
	})); err != nil {
		return err
	}

	// Fan out CALL_NEW_PRODUCER to the other call members via directed
	// routing (RouteToDevice per member). The producer's own device is
	// excluded — it already got the ack. Other participants CALL_CONSUME
	// using { producerId, kind }. A per-target routing failure is logged
	// and does NOT abort the fan-out to the others.
	members, err := h.callState.ListCallMembers(ctx, callRoomID, session.DeviceID)
	if err != nil {
		return err
	}
	newProducerMsg := response.Success(event.CallNewProducer, call.CallNewProducerData{
		ProducerID: producerID,
		Kind:       payload.Kind,
	})
	for _, m := range members {
		if err := h.dispatch.RouteToDevice(ctx, m.UserID, m.DeviceID, newProducerMsg); err != nil {
			slog.Warn("call:produce: route CALL_NEW_PRODUCER to member failed; continuing",
				"socket_id", socketID, "call_room_id", callRoomID, "member_user_id", m.UserID, "member_device_id", m.DeviceID, "error", err.Error())
		}
	}

	slog.Info("call:produce success", "socket_id", socketID, "user_id", userID, "call_room_id", callRoomID, "transport_id", transportID, "kind", string(payload.Kind), "producer_id", producerID)
	return nil
}

// decode pulls the first event argument out of Socket.IO's variadic
// args and unmarshals it into the DTO. Supports JSON objects or
// JSON.stringify (string / []byte). Returns false on any decode
// failure so the caller surfaces a single structural BAD_REQUEST.
func decode(args []any) (call.ProducePayload, bool) {
	var p call.ProducePayload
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
