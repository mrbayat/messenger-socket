// Package callconsume contains the Socket.IO event handler for the
// inbound CALL_CONSUME event — a participant subscribes to another
// participant's published media stream (the inverse of CALL_PRODUCE).
// The orchestration:
//
//  1. Decode → BAD_REQUEST on failure.
//
//  2. Resolve the authenticated session (the !ok branch returns nil
//     silently — the auth middleware already emitted ACCESS_DENIED).
//
//  3. Validate the payload (producerId + callRoomId + rtpCapabilities)
//     → BAD_REQUEST. NOTE: there is no kind field — the producer's kind
//     determines the consumer's kind.
//
//  4. Fetch the call state. Two access-failure branches COLLAPSE to
//     one CALL_NOTFOUND response (same { callRoomId } data):
//     A. the call is missing, OR
//     B. the user is NEITHER the caller NOR the callee.
//     Broader ownership (caller OR callee).
//
//  5. Call the media service Consume RPC, mapping the DTO's callRoomId
//     to the proto's room_id field and forwarding the opaque
//     rtpCapabilities verbatim.
//
//  6. THREE failure paths, all emitting a generic INTERNAL_SERVER_ERROR
//     with distinct server-side logs (same dual-source pattern as
//     CALL_PRODUCE):
//     - UNEXPECTED: the RPC errors → return it (recovery wrapper).
//     - ERROR FIELD: the RPC succeeded but populated response.error
//     (a known proto anti-pattern). Log the error value
//     server-side; emit generic INTERNAL_SERVER_ERROR; return nil.
//     - MISSING ID: the RPC succeeded but the consumer id is empty.
//     Distinct log from the error-field path.
//
//  7. SINGLE EMIT — forward the FULL Consume response to the requesting
//     socket ONLY via CALL_CONSUME_ACK. Unlike CALL_PRODUCE there is NO
//     room broadcast: a subscription is per-consumer and the producer
//     does not need to know who is consuming it. The client needs every
//     field (consumer id, producerId, kind, rtpParameters) to build its
//     mediasoup consumer.
//
// rtpCapabilities (request) and rtpParameters (response) carry SRTP/
// crypto material and are NEVER logged. This handler does NOT touch
// Redis members, the Socket.IO room, or call status.
package callconsume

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

// Handler implements handler.Registrar for the inbound CALL_CONSUME
// event. Stateless beyond its injected dependencies:
//
//   - validator — structural payload validation (fail → BAD_REQUEST)
//   - sessions  — per-socket authenticated identity (caller OR callee)
//   - callState — Redis call-room read (GetCall)
//   - media     — media gRPC client (Consume)
//   - emit      — single-socket ack (no room broadcast)
//   - errors    — centralised SocketErrorResponder
type Handler struct {
	validator call.ConsumeValidator
	sessions  socketsession.SocketSessionStore
	callState call.CallStateStore
	media     port.MediaClient
	dispatch  dispatcher.Dispatcher
	errors    domainsocketio.SocketErrorResponder
}

// NewHandler wires the handler from its dependencies.
func NewHandler(
	validator call.ConsumeValidator,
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
func (Handler) Event() string { return event.CallConsume }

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
		slog.Warn("call:consume not found", "socket_id", socketID, "user_id", userID, "call_room_id", callRoomID, "producer_id", producerID, "error", err.Error())
		_ = h.dispatch.EmitLocal(ctx, socketID, response.Success(event.CallNotFound, call.CallRoomRef{CallRoomID: callRoomID}))
		return nil
	}

	// Single gRPC call. Map the DTO's callRoomId to the proto's room_id
	// and the session's deviceId to device_id; forward rtpCapabilities
	// opaquely. An RPC error is UNEXPECTED → return it so the recovery
	// wrapper emits INTERNAL_SERVER_ERROR.
	resp, err := h.media.Consume(ctx, &mediapb.ConsumeRequest{
		RoomId:          callRoomID,
		DeviceId:        session.DeviceID,
		ProducerId:      producerID,
		RtpCapabilities: payload.RtpCapabilities,
	})
	if err != nil {
		return err
	}

	// ERROR-FIELD anomaly (proto anti-pattern): the RPC succeeded but
	// reported a failure reason. Log it server-side; client gets a
	// generic INTERNAL_SERVER_ERROR.
	if grpcErr := resp.GetError(); grpcErr != "" {
		slog.Warn("call:consume: media returned error field", "socket_id", socketID, "user_id", userID, "call_room_id", callRoomID, "producer_id", producerID, "grpc_response_error", grpcErr)
		_ = h.errors.EmitInternalError(ctx, socketID)
		return nil
	}
	// MISSING-ID anomaly: distinct log from the error-field path.
	if resp.GetId() == "" {
		slog.Warn("call:consume: media returned empty consumer id", "socket_id", socketID, "user_id", userID, "call_room_id", callRoomID, "producer_id", producerID)
		_ = h.errors.EmitInternalError(ctx, socketID)
		return nil
	}

	// Single emit — the FULL response to the requesting socket only.
	// rtpParameters is forwarded verbatim (the client parses it) and is
	// never logged.
	data := call.CallConsumeAckData{
		ID:            resp.GetId(),
		ProducerID:    resp.GetProducerId(),
		Kind:          call.MediaKind(resp.GetKind()),
		RtpParameters: resp.GetRtpParameters(),
		Error:         resp.GetError(),
	}
	if err := h.dispatch.EmitLocal(ctx, socketID, response.Success(event.CallConsumeAck, data)); err != nil {
		return err
	}

	slog.Info("call:consume success", "socket_id", socketID, "user_id", userID, "call_room_id", callRoomID, "producer_id", producerID, "consumer_id", resp.GetId(), "kind", resp.GetKind())
	return nil
}

// decode pulls the first event argument out of Socket.IO's variadic
// args and unmarshals it into the DTO. Supports JSON objects or
// JSON.stringify (string / []byte). Returns false on any decode
// failure so the caller surfaces a single structural BAD_REQUEST.
func decode(args []any) (call.ConsumePayload, bool) {
	var p call.ConsumePayload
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
