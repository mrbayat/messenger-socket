// Package callstart contains the Socket.IO event handler for
// CALL_START — the entry point of the voice/video call-signaling
// flow. The orchestration is:
//
//  1. Decode → BAD_REQUEST on failure.
//
//  2. Resolve the authenticated session. The auth middleware
//     guarantees an entry by the time this runs and already emitted
//     ACCESS_DENIED if not; the defensive !ok branch returns nil
//     silently (no double-emit) — same convention as
//     DIRECT_MESSAGE_SEND.
//
//  3. Validate the payload → BAD_REQUEST on failure (validator's err
//     is observability-only; never reaches the wire).
//
//  4. Self-call guard (calleeId == callerUserId) → BAD_REQUEST.
//
//  5. Call permission — CallPermissionService.CanCall(caller, callee)
//     applies the callee's block list and CallsVisibility setting:
//     - Blocked → emit CALL_BUSY { calleeId } and stop. No reason
//     field: the caller sees an occupied callee, not a block.
//     - Denied  → emit CALL_NOT_ALLOWED { calleeId } and stop.
//     The receiver-side work never runs in either case.
//
//  6. Generate the server-side callRoomId (UUIDv7).
//
//  7. BEFORE notifying anyone: persist the call state and the caller's
//     member record in Redis concurrently (with TTL) — so any follow-up
//     event the caller fires on receiving CALL_RINGING can find the
//     room — and only THEN persist one CALL_INCOMING row per envelope
//     receiverDeviceID in the DeviceEventStore (one AppendBatch,
//     store-assigned seqs). A failed Redis write therefore never leaves
//     a durable row that replays a call that does not exist.
//
//  8. Emit CALL_RINGING to the CALLER socket.
//
//  9. Emit the persisted CALL_INCOMING rows to the callee devices
//     (per-device ciphertext + deviceEventSeq).
//
// Handler-recovery contract: handle() returns nil for ALL handled
// outcomes (success, decode/validation/self-call rejection, permission
// rejection). Non-nil is reserved for genuinely unexpected failures
// (permission-lookup transport error, cache write failure,
// CALL_INCOMING persist failure) which the
// WithErrorRecovery wrapper translates into INTERNAL_SERVER_ERROR
// with generic data — internals are logged server-side, never leaked.
package callstart

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/matfagroup/otelkit/logkit"

	"github.com/matfagroup/otelkit/wskit"
	"github.com/zishang520/socket.io/v2/socket"
	"golang.org/x/sync/errgroup"

	"socket-gateway-service/internal/application/response"
	"socket-gateway-service/internal/application/routing/dispatcher"
	"socket-gateway-service/internal/application/service/callincomingpersist"
	callpermissionsvc "socket-gateway-service/internal/application/service/callpermission"
	"socket-gateway-service/internal/application/socketsession"
	"socket-gateway-service/internal/domain/call"
	"socket-gateway-service/internal/domain/event"
	domainsocketio "socket-gateway-service/internal/domain/socketio"
	socketiohandler "socket-gateway-service/internal/interfaces/socketio/handler"
)

// Handler implements handler.Registrar for CALL_START. Stateless
// beyond its injected dependencies:
//
//   - validator  — structural payload validation (fail → BAD_REQUEST)
//   - sessions   — per-socket authenticated identity (callerUserId)
//   - permission — caller→callee call permission (block + calls privacy)
//   - idgen      — UUIDv7 callRoomId generator
//   - callState  — Redis-backed call-room persistence (owns the TTL)
//   - emit       — single-socket + room emit
//   - incoming   — CALL_INCOMING persist (DeviceEventStore) + emit
//   - notification — async, online-gated call:incoming push when the
//     callee's primary (mobile) device is offline
//   - errors     — centralised SocketErrorResponder (BAD_REQUEST etc.)
type Handler struct {
	validator    call.StartCallValidator
	sessions     socketsession.SocketSessionStore
	permission   callpermissionsvc.CallPermissionService
	idgen        call.CallRoomIDGenerator
	callState    call.CallStateStore
	dispatch     dispatcher.Dispatcher
	incoming     *callincomingpersist.Service
	notification call.CallIncomingNotificationProcessor
	errors       domainsocketio.SocketErrorResponder
}

// NewHandler wires the handler from its dependencies.
//
// notification is an async, online-gated, post-fanout processor.
// Fires a call:incoming push notification when the callee's PRIMARY
// (mobile) device is NOT currently online — same contract as
// DirectMessageSend's MessageNotificationProcessor.
func NewHandler(
	validator call.StartCallValidator,
	sessions socketsession.SocketSessionStore,
	permission callpermissionsvc.CallPermissionService,
	idgen call.CallRoomIDGenerator,
	callState call.CallStateStore,
	dispatch dispatcher.Dispatcher,
	incoming *callincomingpersist.Service,
	notification call.CallIncomingNotificationProcessor,
	errors domainsocketio.SocketErrorResponder,
) *Handler {
	return &Handler{
		validator:    validator,
		sessions:     sessions,
		permission:   permission,
		idgen:        idgen,
		callState:    callState,
		dispatch:     dispatch,
		incoming:     incoming,
		notification: notification,
		errors:       errors,
	}
}

// Event returns the event-name constant this handler binds to.
func (Handler) Event() string { return event.CallStart }

// Bind installs the listener on s. The inner handle() method is
// wrapped by WithErrorRecovery so any panic or unexpected non-nil
// return translates into an INTERNAL_SERVER_ERROR emit to the
// originating socket.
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

	// Identity from the per-socket session store. Auth middleware
	// guarantees an entry by the time this runs and already emitted
	// ACCESS_DENIED otherwise; the !ok branch returns nil silently
	// (no double-emit).
	session, ok := h.sessions.Get(socketID)
	if !ok {
		return nil
	}
	callerUserID := session.UserID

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
	calleeID := strings.TrimSpace(payload.CalleeID)

	// Self-call guard. Calling yourself is nonsensical and would
	// deliver both CALL_RINGING and CALL_INCOMING into the same
	// personal room. Reject as BAD_REQUEST before any block lookup.
	if calleeID == callerUserID {
		slog.WarnContext(ctx, "bad request: self-call rejected",
			slog.String("event", h.Event()),
			slog.String("socket_id", socketID),
			slog.String("caller_id", callerUserID),
			logkit.Component("socketio"),
		)
		_ = h.errors.EmitBadRequest(ctx, socketID)
		return nil
	}

	// Call-permission guard (block + callee's CallsVisibility).
	//
	// On lookup transport error: return the error → the recovery
	// wrapper emits a generic INTERNAL_SERVER_ERROR (call connection
	// is a deliberate, intrusive action — fail CLOSED rather than risk
	// reaching a user who blocked or restricted the caller). The error
	// detail is logged server-side, never leaked.
	permission, err := h.permission.CanCall(ctx, callerUserID, calleeID)
	if err != nil {
		return err
	}
	switch permission {
	case call.CallPermissionAllowed:
	case call.CallPermissionBlocked:
		// Occupied-line cover: CALL_BUSY with calleeId so the client
		// can correlate the attempt. NO reason field — preserves
		// block invisibility.
		slog.Info("call:start blocked; emitting call:busy", "socket_id", socketID, "caller_id", callerUserID, "callee_id", calleeID)
		_ = h.dispatch.EmitLocal(ctx, socketID, response.Success(event.CallBusy, call.CallBusyData{
			CalleeID: calleeID,
		}))
		return nil
	default:
		slog.Info("call:start refused by callee privacy; emitting call:not:allowed", "socket_id", socketID, "caller_id", callerUserID, "callee_id", calleeID)
		_ = h.dispatch.EmitLocal(ctx, socketID, response.Success(event.CallNotAllowed, call.CallNotAllowedData{
			CalleeID: calleeID,
		}))
		return nil
	}

	// Server-assigned room id (UUIDv7).
	callRoomID := h.idgen.NewCallRoomID()

	// Persist call state, record the caller's device as the first
	// member, and persist CALL_INCOMING for every callee device BEFORE
	// notifying anyone — so a follow-up event the caller fires on
	// receiving CALL_RINGING can resolve the room, and a ringing caller
	// means every callee device can get CALL_INCOMING (live or replay).
	// The two Redis writes run concurrently; CALL_INCOMING is persisted
	// only after both succeed, because its rows are durable and would
	// otherwise be replayed for a call that was never created. Any error
	// aborts the flow (no emits) via the recovery wrapper.
	callData := call.CallSignalingData{
		CallerID:       callerUserID,
		CallerDeviceID: session.DeviceID,
		CalleeID:       calleeID,
		CallType:       payload.CallType,
		ChatType:       payload.ChatType,
		Status:         call.CallStatusPending,
		Envelopes:      payload.Envelopes,
	}
	g, gctx := errgroup.WithContext(ctx)
	g.Go(func() error {
		return h.callState.CreateCall(gctx, callRoomID, callData)
	})
	g.Go(func() error {
		return h.callState.AddCallMember(gctx, callRoomID, session.DeviceID, callerUserID)
	})
	if err := g.Wait(); err != nil {
		return err
	}

	incoming, err := h.incoming.Persist(ctx, callincomingpersist.Input{
		CallRoomID:        callRoomID,
		CalleeID:          calleeID,
		CallerID:          callerUserID,
		CallerDeviceID:    session.DeviceID,
		CallerDisplayName: session.DisplayName,
		CallType:          payload.CallType,
		Envelopes:         payload.Envelopes,
		Timestamp:         time.Now().UnixMilli(),
	})
	if err != nil {
		return fmt.Errorf("call-start: persist call:incoming: %w", err)
	}

	// CALL_RINGING → caller socket only. The caller already knows
	// every other detail of their own call; only callRoomId is new.
	if err := h.dispatch.EmitLocal(ctx, socketID, response.Success(event.CallRinging, call.StartCallRingingData{
		CallRoomID: callRoomID,
	})); err != nil {
		return err
	}

	// CALL_INCOMING → the persisted row of each callee device, with its
	// deviceEventSeq. Best-effort: an offline device gets it on replay.
	h.incoming.Emit(ctx, incoming)

	// Async + online-gated: triggers a call:incoming push notification
	// for the callee IF their PRIMARY (mobile) device is offline. Zero
	// hot-path cost (the presence lookup + Kafka publish happen on the
	// AsyncRunner pool); failures are logged + swallowed inside the
	// processor and never affect the call flow. Same contract as
	// DIRECT_MESSAGE_SEND's notification.Process.
	h.notification.Process(
		ctx,
		calleeID,
		callerUserID,
		session.DeviceID,
		callRoomID,
		string(payload.CallType),
		string(payload.ChatType),
		session.DisplayName,
	)

	slog.Info("call:start ringing", "socket_id", socketID, "call_room_id", callRoomID, "caller_id", callerUserID, "callee_id", calleeID)
	return nil
}

// decode pulls the first event argument out of Socket.IO's variadic
// args and unmarshals it into the DTO. Supports JSON objects or
// JSON.stringify (string / []byte). Returns false on any decode
// failure so the caller surfaces a single structural BAD_REQUEST.
func decode(args []any) (call.StartCallPayload, bool) {
	var p call.StartCallPayload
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
