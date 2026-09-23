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
//  5. Run three INDEPENDENT I/O operations concurrently (errgroup):
//     - the media gRPC LeaveRoom RPC,
//     - removing the leaver's device from the call:members Hash (HDEL,
//     no TTL change), and
//     - transitioning call:room's status to ended.
//     If ANY errors at the transport level the whole flow aborts (→
//     INTERNAL_SERVER_ERROR via the recovery wrapper); no fan-out
//     happens. A non-empty partial state (e.g. HDEL done but gRPC
//     failed) is acceptable — the members TTL cleans it up.
//
//     The status write is what makes a leave STICK: every follow-up
//     event gated on AllowsAccept() (CALL_ACCEPT, CALL_RECONNECTED)
//     now collapses to CALL_NOTFOUND instead of resurrecting the call.
//
//  6. The gRPC bool-success result is the proto's anti-pattern. On
//     success=false we LOG and PROCEED anyway (the user is leaving
//     regardless; partial media-service state is acceptable) — this is
//     the opposite of CALL_MUTE_TOGGLE, which aborts.
//
//  7. Fan out CALL_ENDED { callRoomId, userId } to the remaining call
//     members via directed routing (RouteToDevice per member). Member
//     resolution is status-aware:
//     - pending + leaver is the caller → notify every
//     receiverDeviceID from CallSignalingData.Envelopes (the
//     ringing callee devices; they are not yet in call:members).
//     - otherwise → ListCallMembers from the call:members Hash.
//     The leaver's own device is excluded (already removed from the
//     Hash when using ListCallMembers; envelopes never include the
//     caller). A per-target routing failure is logged and does not
//     abort the fan-out to the others.
//
//  8. When the call is still pending AND the leaver is the original
//     caller, fire an async call:ended push notification for the
//     callee (online-gated — same contract as CALL_START's
//     call:incoming). Payload carries only callerUserId + callRoomId.
//
// No sensitive identity is logged in the foreign-user branch.
package callleaved

import (
	"context"
	"encoding/json"
	"log/slog"
	"strings"

	"github.com/matfagroup/otelkit/logkit"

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

// Handler implements handler.Registrar for the inbound CALL_LEAVED
// event. Stateless beyond its injected dependencies:
//
//   - validator     — structural payload validation (fail → BAD_REQUEST)
//   - sessions      — per-socket authenticated identity (caller OR callee)
//   - callState     — Redis call-room read + members SET
//   - media         — media gRPC client (LeaveRoom)
//   - rooms         — Socket.IO room membership (per-socket Leave + EvictAll)
//   - emit          — room broadcast (call:ended) + single-socket (notfound)
//   - notification  — async, online-gated call:ended push when the
//     caller cancels a pending (ringing) call and the callee's
//     primary (mobile) device is offline
//   - errors        — centralised SocketErrorResponder
type Handler struct {
	validator    call.EndCallValidator
	sessions     socketsession.SocketSessionStore
	callState    call.CallStateStore
	media        port.MediaClient
	rooms        port.RoomJoiner
	emit         port.Emitter
	dispatch     dispatcher.Dispatcher
	notification call.CallEndedNotificationProcessor
	errors       domainsocketio.SocketErrorResponder
}

// NewHandler wires the handler from its dependencies.
//
// notification is an async, online-gated, post-fanout processor.
// Fires a call:ended push notification when the caller cancels a
// still-pending call AND the callee's PRIMARY (mobile) device is
// NOT currently online — same contract as CallStart's
// CallIncomingNotificationProcessor.
func NewHandler(
	validator call.EndCallValidator,
	sessions socketsession.SocketSessionStore,
	callState call.CallStateStore,
	media port.MediaClient,
	rooms port.RoomJoiner,
	emit port.Emitter,
	dispatch dispatcher.Dispatcher,
	notification call.CallEndedNotificationProcessor,
	errors domainsocketio.SocketErrorResponder,
) *Handler {
	return &Handler{
		validator:    validator,
		sessions:     sessions,
		callState:    callState,
		media:        media,
		rooms:        rooms,
		emit:         emit,
		dispatch:     dispatch,
		notification: notification,
		errors:       errors,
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
	callData, err := h.callState.RequireCallMember(ctx, callRoomID, session.DeviceID)
	if err != nil {
		slog.Warn("call:leaved not found", "socket_id", socketID, "user_id", userID, "call_room_id", callRoomID, "error", err.Error())
		_ = h.dispatch.EmitLocal(ctx, socketID, response.Success(event.CallNotFound, call.CallRoomRef{CallRoomID: callRoomID}))
		return nil
	}

	// Independent I/O in parallel: tell the media service the user left,
	// drop their device from the members Hash, and mark the call ended.
	// The three touch different backends / keys (gRPC, call:members,
	// call:room) so they cannot interfere. A transport error in any of
	// them aborts (→ INTERNAL_SERVER_ERROR via the wrapper) before any
	// broadcast/eviction.
	//
	// The status write does NOT affect the fan-out below: callData is
	// the snapshot taken by RequireCallMember above, so the pending-based
	// target resolution and notification gate still see the call's state
	// as it was on arrival.
	var leaveResp *mediapb.LeaveRoomResponse
	g, gctx := errgroup.WithContext(ctx)
	g.Go(func() error {
		resp, lErr := h.media.LeaveRoom(gctx, &mediapb.LeaveRoomRequest{RoomId: callRoomID, DeviceId: session.DeviceID})
		if lErr != nil {
			return lErr
		}
		leaveResp = resp
		return nil
	})
	g.Go(func() error {
		return h.callState.RemoveCallMember(gctx, callRoomID, session.DeviceID)
	})
	g.Go(func() error {
		return h.callState.UpdateCallStatus(gctx, callRoomID, call.CallStatusEnded)
	})
	if err := g.Wait(); err != nil {
		return err
	}

	// bool-success anti-pattern: on false we LOG and PROCEED (the user
	// is leaving regardless; partial media-service state is acceptable).
	if !leaveResp.GetSuccess() {
		slog.Warn("call:leaved: media LeaveRoom returned success=false; proceeding", "socket_id", socketID, "user_id", userID, "call_room_id", callRoomID)
	}

	// Fan out CALL_ENDED to the remaining participants via directed
	// routing. Member resolution:
	//   - pending + leaver is the caller → envelope receiverDeviceIDs
	//     (callee devices still ringing; not yet in call:members).
	//   - otherwise → remaining entries in the call:members Hash.
	members, err := resolveEndedTargets(ctx, h.callState, callRoomID, callData, userID)
	if err != nil {
		return err
	}
	endedMsg := response.Success(event.CallEnded, call.CallEndedData{
		CallRoomID: callRoomID,
		UserID:     userID,
	})
	for _, m := range members {
		if err := h.dispatch.RouteToDevice(ctx, m.UserID, m.DeviceID, endedMsg); err != nil {
			slog.Warn("call:leaved: route CALL_ENDED to member failed; continuing",
				"socket_id", socketID, "call_room_id", callRoomID, "member_user_id", m.UserID, "member_device_id", m.DeviceID, "error", err.Error())
		}
	}

	// Async + online-gated: when the caller cancels a still-pending
	// (ringing) call, trigger a call:ended push for the callee IF
	// their PRIMARY (mobile) device is offline. Zero hot-path cost
	// (presence lookup + Kafka publish happen on the AsyncRunner
	// pool); failures are logged + swallowed inside the processor
	// and never affect the leave flow. Same contract as CALL_START's
	// notification.Process. Payload carries only callerUserId +
	// callRoomId.
	if callData.Status == call.CallStatusPending && userID == callData.CallerID {
		h.notification.Process(ctx, callData.CalleeID, callData.CallerID, callRoomID)
	}

	return nil
}

// resolveEndedTargets picks who receives CALL_ENDED after a leave.
// When the call is still pending and the leaver is the original
// caller, the callee devices have not joined call:members yet — fan
// out to every envelope receiverDeviceID instead. Otherwise use the
// remaining Hash members.
func resolveEndedTargets(
	ctx context.Context,
	store call.CallStateStore,
	callRoomID string,
	callData call.CallSignalingData,
	leaverUserID string,
) ([]call.CallMember, error) {
	if callData.Status == call.CallStatusPending && leaverUserID == callData.CallerID {
		return membersFromEnvelopes(callData), nil
	}
	return store.ListCallMembers(ctx, callRoomID, "")
}

// membersFromEnvelopes builds CallMember entries from the call-start
// envelopes (DeviceID = receiverDeviceID, UserID = persisted callee).
// Empty receiverDeviceID entries are skipped defensively.
func membersFromEnvelopes(data call.CallSignalingData) []call.CallMember {
	out := make([]call.CallMember, 0, len(data.Envelopes))
	for _, env := range data.Envelopes {
		if env.ReceiverDeviceID == "" {
			continue
		}
		out = append(out, call.CallMember{
			UserID:   data.CalleeID,
			DeviceID: env.ReceiverDeviceID,
		})
	}
	return out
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
