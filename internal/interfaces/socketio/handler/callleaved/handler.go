// Package callleaved contains the Socket.IO event handler for the
// inbound CALL_LEAVED event — a participant leaves the call. It is the
// FIRST chatType-conditional event and the first lifecycle-teardown
// event. The orchestration:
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
//  5. Run two INDEPENDENT I/O operations concurrently (errgroup):
//     - the media gRPC LeaveRoom RPC, and
//     - removing the user from the call:members SET (SREM, no TTL
//     change).
//     If EITHER errors at the transport level the whole flow aborts (→
//     INTERNAL_SERVER_ERROR via the recovery wrapper); no broadcast or
//     eviction happens. A non-empty partial state (e.g. SREM done but
//     gRPC failed) is acceptable — the members TTL cleans it up.
//
//  6. The gRPC bool-success result is the proto's anti-pattern. On
//     success=false we LOG and PROCEED anyway (the user is leaving
//     regardless; partial media-service state is acceptable) — this is
//     the opposite of CALL_MUTE, which aborts.
//
//  7. For a DIRECT call only, transition the status ringing/active →
//     ended (a 1:1 leave ends the call). A GROUP call keeps its status.
//
//  8. Broadcast CALL_ENDED { callRoomId, userId } to the WHOLE call
//     room — INCLUDING the leaver (its client needs the event to tear
//     down its UI). Done BEFORE eviction so the to-be-evicted sockets
//     still receive it.
//
//  9. chatType-conditional eviction (AFTER the broadcast):
//     - DIRECT → EvictAll: every socket leaves the room (call over
//     for both parties; the other party is not stranded).
//     - GROUP  → Leave: only the leaver's socket leaves; the call
//     continues for the rest.
//
// No sensitive identity is logged in the foreign-user branch.
package callleaved

import (
	"context"
	"encoding/json"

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
	"socket-gateway-service/pkg/logger"
)

// Handler implements handler.Registrar for the inbound CALL_LEAVED
// event. Stateless beyond its injected dependencies:
//
//   - validator — structural payload validation (fail → BAD_REQUEST)
//   - sessions  — per-socket authenticated identity (caller OR callee)
//   - callState — Redis call-room read + status transition + members SET
//   - media     — media gRPC client (LeaveRoom)
//   - rooms     — Socket.IO room membership (per-socket Leave + EvictAll)
//   - emit      — room broadcast (call:ended) + single-socket (notfound)
//   - errors    — centralised SocketErrorResponder
type Handler struct {
	validator call.EndCallValidator
	sessions  socketsession.SocketSessionStore
	callState call.CallStateStore
	media     port.MediaClient
	rooms     port.RoomJoiner
	emit      port.Emitter
	dispatch  dispatcher.Dispatcher
	errors    domainsocketio.SocketErrorResponder
}

// NewHandler wires the handler from its dependencies.
func NewHandler(
	validator call.EndCallValidator,
	sessions socketsession.SocketSessionStore,
	callState call.CallStateStore,
	media port.MediaClient,
	rooms port.RoomJoiner,
	emit port.Emitter,
	dispatch dispatcher.Dispatcher,
	errors domainsocketio.SocketErrorResponder,
) *Handler {
	return &Handler{
		validator: validator,
		sessions:  sessions,
		callState: callState,
		media:     media,
		rooms:     rooms,
		emit:      emit,
		dispatch:  dispatch,
		errors:    errors,
	}
}

// Event returns the event-name constant this handler binds to.
func (Handler) Event() string { return event.CallLeaved }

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
		logger.Info("call:leaved not found (missing)", "socket_id", socketID, "user_id", userID, "call_room_id", callRoomID)
		_ = h.dispatch.EmitLocal(ctx, socketID, response.Success(event.CallNotFound, call.CallRoomRef{CallRoomID: callRoomID}))
		return nil
	}
	if callData.CallerID != userID && callData.CalleeID != userID {
		logger.Warn("call:leaved not found (user is not a participant)", "socket_id", socketID, "user_id", userID, "call_room_id", callRoomID)
		_ = h.dispatch.EmitLocal(ctx, socketID, response.Success(event.CallNotFound, call.CallRoomRef{CallRoomID: callRoomID}))
		return nil
	}

	// Independent I/O in parallel: tell the media service the user left
	// AND drop them from the members SET. A transport error in either
	// aborts (→ INTERNAL_SERVER_ERROR via the wrapper) before any
	// broadcast/eviction.
	var leaveResp *mediapb.LeaveRoomResponse
	g, gctx := errgroup.WithContext(ctx)
	g.Go(func() error {
		resp, lErr := h.media.LeaveRoom(gctx, &mediapb.LeaveRoomRequest{RoomId: callRoomID, UserId: userID})
		if lErr != nil {
			return lErr
		}
		leaveResp = resp
		return nil
	})
	g.Go(func() error {
		return h.callState.RemoveCallMember(gctx, callRoomID, userID)
	})
	if err := g.Wait(); err != nil {
		return err
	}

	// bool-success anti-pattern: on false we LOG and PROCEED (the user
	// is leaving regardless; partial media-service state is acceptable).
	if !leaveResp.GetSuccess() {
		logger.Warn("call:leaved: media LeaveRoom returned success=false; proceeding", "socket_id", socketID, "user_id", userID, "call_room_id", callRoomID)
	}

	isDirect := callData.ChatType == call.ChatTypeDirect

	// DIRECT leave ends the call → terminal status. GROUP keeps 'active'.
	if isDirect {
		if err := h.callState.UpdateCallStatus(ctx, callRoomID, call.CallStatusEnded); err != nil {
			return err
		}
	}

	// Broadcast to the WHOLE room INCLUDING the leaver, BEFORE eviction
	// (so the sockets about to be evicted still receive it).
	// TODO(routing): call media-room signaling not migrated — call:members resolve → Route(user,device), deliver-to-all-incl-producer (see directed-routing-cutover-migration-map.md §STOP-1)
	// if err := h.emit.EmitToRoom(ctx, room.Call(callRoomID), response.Success(event.CallEnded, call.CallEndedData{
	// 	CallRoomID: callRoomID,
	// 	UserID:     userID,
	// })); err != nil {
	// 	return err
	// }

	// chatType-conditional eviction.
	// TODO(routing): call media-room signaling not migrated — call:members resolve → Route(user,device), deliver-to-all-incl-producer (see directed-routing-cutover-migration-map.md §STOP-1)
	// if isDirect {
	// 	if err := h.rooms.EvictAll(ctx, room.Call(callRoomID)); err != nil {
	// 		return err
	// 	}
	// 	logger.Info("call:leaved DIRECT — room evicted", "socket_id", socketID, "user_id", userID, "call_room_id", callRoomID)
	// } else {
	// 	if err := h.rooms.Leave(ctx, socketID, room.Call(callRoomID)); err != nil {
	// 		return err
	// 	}
	// 	logger.Info("call:leaved GROUP — leaver evicted", "socket_id", socketID, "user_id", userID, "call_room_id", callRoomID)
	// }

	return nil
}

// decode pulls the first event argument out of Socket.IO's variadic
// args and unmarshals it into the DTO. Supports JSON objects or
// JSON.stringify (string / []byte). Returns false on any decode
// failure so the caller surfaces a single structural BAD_REQUEST.
func decode(args []any) (call.EndCallPayload, bool) {
	var p call.EndCallPayload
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
