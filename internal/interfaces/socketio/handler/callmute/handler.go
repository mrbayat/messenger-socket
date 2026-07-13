// Package callmute contains the Socket.IO event handler for the
// inbound CALL_MUTE event — a participant mutes a producer in the call.
// This is the FIRST fire-and-forget call event: on success the server
// emits NOTHING back. The orchestration:
//
//  1. Decode → BAD_REQUEST on failure.
//
//  2. Resolve the authenticated session (the !ok branch returns nil
//     silently — the auth middleware already emitted ACCESS_DENIED).
//
//  3. Validate the payload (producerId + callRoomId) → BAD_REQUEST.
//
//  4. Fetch the call state. Two access-failure branches COLLAPSE to
//     one CALL_NOTFOUND response (same { callRoomId } data):
//     A. the call is missing, OR
//     B. the user is NEITHER the caller NOR the callee.
//     Broader ownership (caller OR callee) — the gateway does NOT
//     enforce "only the producer's publisher may mute it" (that needs a
//     producer→user lookup); the media service may enforce stricter
//     ownership internally (a rejection surfaces as success=false →
//     INTERNAL_SERVER_ERROR below).
//
//  5. Call the media service MuteProducer RPC, mapping the DTO's
//     callRoomId to the proto's room_id field.
//
//  6. Failure handling:
//     - UNEXPECTED: the RPC errors → return it (recovery wrapper →
//     INTERNAL_SERVER_ERROR).
//     - SUCCESS=FALSE: the RPC succeeded but reported failure (the
//     proto's bool-success anti-pattern). Log + emit
//     INTERNAL_SERVER_ERROR. A proto3 bool defaults to false, so a
//     zero/absent value is treated as failure too.
//
//  7. SUCCESS — emit NOTHING. The muting client already updated its own
//     UI optimistically; there is no data to return. (A future product
//     UX may want a CALL_PRODUCER_MUTED broadcast to other participants;
//     the spec does not require it and it is deferred.)
//
// No room broadcast, no Redis writes, no socket-room change, no status
// update. Unmute is a separate event.
package callmute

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

// Handler implements handler.Registrar for the inbound CALL_MUTE
// event. Stateless beyond its injected dependencies:
//
//   - validator — structural payload validation (fail → BAD_REQUEST)
//   - sessions  — per-socket authenticated identity (caller OR callee)
//   - callState — Redis call-room read (GetCall)
//   - media     — media gRPC client (MuteProducer)
//   - emit      — single-socket emit (call:notfound only; no success ack)
//   - errors    — centralised SocketErrorResponder
type Handler struct {
	validator call.MuteProducerValidator
	sessions  socketsession.SocketSessionStore
	callState call.CallStateStore
	media     port.MediaClient
	dispatch  dispatcher.Dispatcher
	errors    domainsocketio.SocketErrorResponder
}

// NewHandler wires the handler from its dependencies.
func NewHandler(
	validator call.MuteProducerValidator,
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
func (Handler) Event() string { return event.CallMute }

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
		logger.Info("call:mute not found (missing)", "socket_id", socketID, "user_id", userID, "call_room_id", callRoomID, "producer_id", payload.ProducerID)
		_ = h.dispatch.EmitLocal(ctx, socketID, response.Success(event.CallNotFound, call.CallRoomRef{CallRoomID: callRoomID}))
		return nil
	}
	if callData.CallerID != userID && callData.CalleeID != userID {
		logger.Warn("call:mute not found (user is not a participant)", "socket_id", socketID, "user_id", userID, "call_room_id", callRoomID, "producer_id", payload.ProducerID)
		_ = h.dispatch.EmitLocal(ctx, socketID, response.Success(event.CallNotFound, call.CallRoomRef{CallRoomID: callRoomID}))
		return nil
	}

	// Single gRPC call. Map the DTO's callRoomId to the proto's room_id
	// field. An RPC error is UNEXPECTED → return it so the recovery
	// wrapper emits INTERNAL_SERVER_ERROR.
	resp, err := h.media.MuteProducer(ctx, &mediapb.MuteProducerRequest{
		RoomId:     callRoomID,
		UserId:     userID,
		ProducerId: payload.ProducerID,
	})
	if err != nil {
		return err
	}

	// success=false anomaly (proto bool-success anti-pattern): the RPC
	// succeeded but reported failure. A proto3 bool defaults to false,
	// so !GetSuccess() also covers an absent value. Emit a generic
	// INTERNAL_SERVER_ERROR; never forward the bool to the client.
	if !resp.GetSuccess() {
		logger.Warn("call:mute: media returned success=false", "socket_id", socketID, "user_id", userID, "call_room_id", callRoomID, "producer_id", payload.ProducerID)
		_ = h.errors.EmitInternalError(ctx, socketID)
		return nil
	}

	// SUCCESS — fire-and-forget: emit NOTHING to the client.
	logger.Info("call:mute success", "socket_id", socketID, "user_id", userID, "call_room_id", callRoomID, "producer_id", payload.ProducerID)
	return nil
}

// decode pulls the first event argument out of Socket.IO's variadic
// args and unmarshals it into the DTO. Supports JSON objects or
// JSON.stringify (string / []byte). Returns false on any decode
// failure so the caller surfaces a single structural BAD_REQUEST.
func decode(args []any) (call.MuteProducerPayload, bool) {
	var p call.MuteProducerPayload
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
