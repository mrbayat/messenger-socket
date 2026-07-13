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
//     b. CALL_NEW_PRODUCER → the call's Socket.IO room, EXCLUDING the
//     producer's own socket (it already got the ack). This is the
//     first broadcast use of the room joined on CALL_JOIN; other
//     participants use { producerId, kind } to CALL_CONSUME.
//
// This handler does NOT touch Redis members, the Socket.IO room
// membership, or call status. rtpParameters carry SRTP/crypto material
// and are NEVER logged.
package callproduce

import (
	"context"
	"encoding/json"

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
	"socket-gateway-service/pkg/logger"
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
		_ = wrapped(context.Background(), socketID, args)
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
		_ = err
		_ = h.errors.EmitBadRequest(ctx, socketID)
		return nil
	}
	callRoomID := payload.CallRoomID

	callData, found, err := h.callState.GetCall(ctx, callRoomID)
	if err != nil {
		return err
	}

	// Branch A: call missing. Branch B: user is neither caller nor
	// callee. BOTH collapse to the identical CALL_NOTFOUND response so
	// neither call existence nor participant identity can be probed.
	// The foreign-user log records the FACT only — never callerId/
	// calleeId.
	if !found {
		logger.Info("call:produce not found (missing)", "socket_id", socketID, "user_id", userID, "call_room_id", callRoomID, "transport_id", payload.TransportID)
		_ = h.dispatch.EmitLocal(ctx, socketID, response.Success(event.CallNotFound, call.CallRoomRef{CallRoomID: callRoomID}))
		return nil
	}
	if callData.CallerID != userID && callData.CalleeID != userID {
		logger.Warn("call:produce not found (user is not a participant)", "socket_id", socketID, "user_id", userID, "call_room_id", callRoomID, "transport_id", payload.TransportID)
		_ = h.dispatch.EmitLocal(ctx, socketID, response.Success(event.CallNotFound, call.CallRoomRef{CallRoomID: callRoomID}))
		return nil
	}

	// Single gRPC call. Map the DTO's callRoomId to the proto's room_id
	// field; forward rtpParameters opaquely. An RPC error is UNEXPECTED
	// → return it so the recovery wrapper emits INTERNAL_SERVER_ERROR.
	resp, err := h.media.Produce(ctx, &mediapb.ProduceRequest{
		RoomId:        callRoomID,
		UserId:        userID,
		TransportId:   payload.TransportID,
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
		logger.Warn("call:produce: media returned error field", "socket_id", socketID, "user_id", userID, "call_room_id", callRoomID, "transport_id", payload.TransportID, "kind", string(payload.Kind), "grpc_response_error", grpcErr)
		_ = h.errors.EmitInternalError(ctx, socketID)
		return nil
	}
	// MISSING-ID anomaly: distinct log from the error-field path.
	if resp.GetProducerId() == "" {
		logger.Warn("call:produce: media returned empty producer id", "socket_id", socketID, "user_id", userID, "call_room_id", callRoomID, "transport_id", payload.TransportID, "kind", string(payload.Kind))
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

	// Broadcast to the call room EXCLUDING the producer's own socket
	// (it already got the ack). Other participants CALL_CONSUME using
	// { producerId, kind }.
	// TODO(routing): call media-room signaling not migrated — call:members resolve → Route(user,device), deliver-to-all-incl-producer (see directed-routing-cutover-migration-map.md §STOP-1)
	// if err := h.emit.EmitToRoomExcept(ctx, room.Call(callRoomID), socketID, response.Success(event.CallNewProducer, call.CallNewProducerData{
	// 	ProducerID: producerID,
	// 	Kind:       payload.Kind,
	// })); err != nil {
	// 	return err
	// }

	logger.Info("call:produce success", "socket_id", socketID, "user_id", userID, "call_room_id", callRoomID, "transport_id", payload.TransportID, "kind", string(payload.Kind), "producer_id", producerID)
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
