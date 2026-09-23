// Package callgetproducers contains the Socket.IO event handler for
// the inbound CALL_GET_PRODUCERS event — a participant polls for the
// producers already published in the call room. Used mainly by
// mid-call joiners who arrive after others have produced and missed the
// live CALL_NEW_PRODUCER broadcasts. The orchestration:
//
//  1. Decode → BAD_REQUEST on failure.
//
//  2. Resolve the authenticated session (the !ok branch returns nil
//     silently — the auth middleware already emitted ACCESS_DENIED).
//
//  3. Validate the payload (callRoomId) → BAD_REQUEST.
//
//  4. Fetch the call state. Two access-failure branches COLLAPSE to
//     one CALL_NOTFOUND response (same { callRoomId } data):
//     A. the call is missing, OR
//     B. the user is NEITHER the caller NOR the callee.
//     Broader ownership (caller OR callee).
//
//  5. Call the media service GetProducers RPC, mapping the DTO's
//     callRoomId to the proto's room_id field. An RPC error is the ONLY
//     failure mode — this response has NO error field, so there is no
//     dual-source error check (unlike CALL_PRODUCE / CALL_CONSUME).
//
//  6. SINGLE EMIT — forward the producers list to the requesting socket
//     via CALL_GET_PRODUCERS_ACK. An EMPTY list is a valid success (no
//     one has produced yet); it is emitted as `[]`, never treated as an
//     error. Producers are forwarded as-is — peerId is not inferred or
//     transformed.
//
// This is the simplest call event: pure lookup + forward. No room
// broadcast, no Redis writes, no socket-room change, no status update.
//
// NOTE (tech debt): polling is a known anti-pattern. A future
// server-streaming push of producer-added/closed events should replace
// this RPC + the CALL_PRODUCE broadcast.
package callgetproducers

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
// CALL_GET_PRODUCERS event. Stateless beyond its injected
// dependencies:
//
//   - validator — structural payload validation (fail → BAD_REQUEST)
//   - sessions  — per-socket authenticated identity (caller OR callee)
//   - callState — Redis call-room read (GetCall)
//   - media     — media gRPC client (GetProducers)
//   - emit      — single-socket ack (no room broadcast)
//   - errors    — centralised SocketErrorResponder
type Handler struct {
	validator call.GetProducersValidator
	sessions  socketsession.SocketSessionStore
	callState call.CallStateStore
	media     port.MediaClient
	dispatch  dispatcher.Dispatcher
	errors    domainsocketio.SocketErrorResponder
}

// NewHandler wires the handler from its dependencies.
func NewHandler(
	validator call.GetProducersValidator,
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
func (Handler) Event() string { return event.CallGetProducers }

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
		slog.Warn("call:get:producers not found", "socket_id", socketID, "user_id", userID, "call_room_id", callRoomID, "error", err.Error())
		_ = h.dispatch.EmitLocal(ctx, socketID, response.Success(event.CallNotFound, call.CallRoomRef{CallRoomID: callRoomID}))
		return nil
	}

	// Single gRPC call. Map the DTO's callRoomId to the proto's room_id
	// and the session's deviceId to device_id. An RPC error is the only
	// failure mode → return it so the recovery wrapper emits
	// INTERNAL_SERVER_ERROR.
	resp, err := h.media.GetProducers(ctx, &mediapb.GetProducersRequest{
		RoomId:   callRoomID,
		DeviceId: session.DeviceID,
	})
	if err != nil {
		return err
	}

	// Map the producers list. An empty list is a valid success — the
	// slice is pre-allocated so it serialises as `[]`, never null.
	src := resp.GetProducers()
	producers := make([]call.CallProducerInfo, 0, len(src))
	for _, p := range src {
		producers = append(producers, call.CallProducerInfo{
			ProducerID: p.GetProducerId(),
			PeerID:     p.GetPeerId(),
			Kind:       call.MediaKind(p.GetKind()),
		})
	}

	if err := h.dispatch.EmitLocal(ctx, socketID, response.Success(event.CallGetProducersAck, call.CallGetProducersAckData{
		Producers: producers,
	})); err != nil {
		return err
	}

	slog.Info("call:get:producers success", "socket_id", socketID, "user_id", userID, "call_room_id", callRoomID, "producer_count", len(producers))
	return nil
}

// decode pulls the first event argument out of Socket.IO's variadic
// args and unmarshals it into the DTO. Supports JSON objects or
// JSON.stringify (string / []byte). Returns false on any decode
// failure so the caller surfaces a single structural BAD_REQUEST.
func decode(args []any) (call.GetProducersPayload, bool) {
	var p call.GetProducersPayload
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
