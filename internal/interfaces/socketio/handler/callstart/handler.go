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
//  5. Block check — "has the CALLEE blocked the CALLER?". Parameter
//     order IsBlocked(blockerID=calleeId, blockedID=callerUserId).
//     On block → emit a generic CALL_REJECTED (empty data, no reason)
//     and stop; the receiver-side work never runs. The empty data is
//     deliberate: it preserves block invisibility (the caller cannot
//     distinguish "blocked" from other rejection sources that arrive
//     in later phases).
//
//  6. Generate the server-side callRoomId (UUIDv7).
//
//  7. Persist the call state in Redis (with TTL) and resolve callee
//     online presence (IsOnline) concurrently BEFORE notifying anyone
//     — so any follow-up event the caller fires on receiving
//     CALL_RINGING can find the room, and CALL_RINGING can carry
//     isOnlineCallee.
//
//  8. Emit CALL_RINGING to the CALLER socket.
//
//  9. Emit CALL_INCOMING to each callee device listed in envelopes
//     via RouteToDevice (per-device ciphertext).
//
// Handler-recovery contract: handle() returns nil for ALL handled
// outcomes (success, decode/validation/self-call rejection, block
// rejection). Non-nil is reserved for genuinely unexpected failures
// (block-service transport error, cache write failure) which the
// WithErrorRecovery wrapper translates into INTERNAL_SERVER_ERROR
// with generic data — internals are logged server-side, never leaked.
package callstart

import (
	"context"
	"encoding/json"
	"log/slog"

	"github.com/matfagroup/otelkit/wskit"
	"github.com/zishang520/socket.io/v2/socket"
	"golang.org/x/sync/errgroup"

	"socket-gateway-service/internal/application/response"
	"socket-gateway-service/internal/application/routing/dispatcher"
	userblocksvc "socket-gateway-service/internal/application/service/userblock"
	useronlinedevicessvc "socket-gateway-service/internal/application/service/useronlinedevices"
	"socket-gateway-service/internal/application/socketsession"
	"socket-gateway-service/internal/domain/call"
	"socket-gateway-service/internal/domain/event"
	domainsocketio "socket-gateway-service/internal/domain/socketio"
	socketiohandler "socket-gateway-service/internal/interfaces/socketio/handler"
)

// Handler implements handler.Registrar for CALL_START. Stateless
// beyond its injected dependencies:
//
//   - validator     — structural payload validation (fail → BAD_REQUEST)
//   - sessions      — per-socket authenticated identity (callerUserId)
//   - userBlocks    — block-list lookup on the privacy-sensitive guard
//   - idgen         — UUIDv7 callRoomId generator
//   - callState     — Redis-backed call-room persistence (owns the TTL)
//   - onlineDevices — Redis online-devices registry (callee IsOnline)
//   - emit          — single-socket + room emit
//   - notification  — async, online-gated call:incoming push when the
//     callee's primary (mobile) device is offline
//   - errors        — centralised SocketErrorResponder (BAD_REQUEST etc.)
type Handler struct {
	validator     call.StartCallValidator
	sessions      socketsession.SocketSessionStore
	userBlocks    userblocksvc.UserBlockService
	idgen         call.CallRoomIDGenerator
	callState     call.CallStateStore
	onlineDevices useronlinedevicessvc.UserOnlineDevicesService
	dispatch      dispatcher.Dispatcher
	notification  call.CallIncomingNotificationProcessor
	errors        domainsocketio.SocketErrorResponder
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
	userBlocks userblocksvc.UserBlockService,
	idgen call.CallRoomIDGenerator,
	callState call.CallStateStore,
	onlineDevices useronlinedevicessvc.UserOnlineDevicesService,
	dispatch dispatcher.Dispatcher,
	notification call.CallIncomingNotificationProcessor,
	errors domainsocketio.SocketErrorResponder,
) *Handler {
	return &Handler{
		validator:     validator,
		sessions:      sessions,
		userBlocks:    userBlocks,
		idgen:         idgen,
		callState:     callState,
		onlineDevices: onlineDevices,
		dispatch:      dispatch,
		notification:  notification,
		errors:        errors,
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
		// Validator's err carries per-field detail for server-side
		// diagnostics. NEVER forwarded to the wire — the client
		// receives the categorical BAD_REQUEST with data: {}.
		_ = err
		_ = h.errors.EmitBadRequest(ctx, socketID)
		return nil
	}

	// Self-call guard. Calling yourself is nonsensical and would
	// deliver both CALL_RINGING and CALL_INCOMING into the same
	// personal room. Reject as BAD_REQUEST before any block lookup.
	if payload.CalleeID == callerUserID {
		slog.Info("call:start self-call rejected", "socket_id", socketID, "caller_id", callerUserID)
		_ = h.errors.EmitBadRequest(ctx, socketID)
		return nil
	}

	// Block-validation guard.
	//
	// Direction: "has the CALLEE (the blocker) blocked the CALLER
	// (the blocked)?" — preventing the caller from reaching someone
	// who blocked them. IsBlocked's parameter order is
	// (blockerID, blockedID); the call below honours that.
	//
	// On block-service transport error: return the error → the
	// recovery wrapper emits a generic INTERNAL_SERVER_ERROR (call
	// connection is a deliberate, intrusive action — fail CLOSED
	// rather than risk reaching a user who may have blocked the
	// caller). The error detail is logged server-side, never leaked.
	blocked, err := h.userBlocks.IsBlocked(ctx, payload.CalleeID, callerUserID)
	if err != nil {
		return err
	}
	if blocked {
		// Generic CALL_REJECTED with empty data — NO reason field,
		// NO callerId echo. Preserves block invisibility.
		slog.Info("call:start blocked; emitting call:rejected", "socket_id", socketID, "caller_id", callerUserID)
		_ = h.dispatch.EmitLocal(ctx, socketID, response.Success(event.CallRejected, struct{}{}))
		return nil
	}

	// Server-assigned room id (UUIDv7).
	callRoomID := h.idgen.NewCallRoomID()

	// Persist call state, record the caller's device as the first
	// member, AND resolve callee online presence BEFORE notifying
	// anyone — so a follow-up event the caller fires on receiving
	// CALL_RINGING can resolve the room, and CALL_RINGING itself can
	// carry isOnlineCallee. The three lookups/writes are INDEPENDENT
	// and run concurrently (errgroup); any transport error aborts the
	// flow (no emits) via the recovery wrapper.
	callData := call.CallSignalingData{
		CallerID:       callerUserID,
		CallerDeviceID: session.DeviceID,
		CalleeID:       payload.CalleeID,
		CallType:       payload.CallType,
		ChatType:       payload.ChatType,
		Status:         call.CallStatusPending,
		Envelopes:      payload.Envelopes,
	}
	var isOnlineCallee bool
	g, gctx := errgroup.WithContext(ctx)
	g.Go(func() error {
		return h.callState.CreateCall(gctx, callRoomID, callData)
	})
	g.Go(func() error {
		return h.callState.AddCallMember(gctx, callRoomID, session.DeviceID, callerUserID)
	})
	g.Go(func() error {
		online, err := h.onlineDevices.IsOnline(gctx, payload.CalleeID)
		if err != nil {
			return err
		}
		isOnlineCallee = online
		return nil
	})
	if err := g.Wait(); err != nil {
		return err
	}

	// CALL_RINGING → caller socket only. The caller already knows
	// every other detail of their own call; callRoomId and
	// isOnlineCallee are the new facts.
	if err := h.dispatch.EmitLocal(ctx, socketID, response.Success(event.CallRinging, call.StartCallRingingData{
		CallRoomID:     callRoomID,
		IsOnlineCallee: isOnlineCallee,
	})); err != nil {
		return err
	}

	// CALL_INCOMING → one emit per callee device from envelopes. If a
	// device is offline the route is a harmless no-op.
	for _, env := range payload.Envelopes {
		if err := h.dispatch.RouteToDevice(ctx, payload.CalleeID, env.ReceiverDeviceID, response.Success(event.CallIncoming, call.StartCallIncomingData{
			CallRoomID:     callRoomID,
			CallerID:       callerUserID,
			CallerDeviceID: session.DeviceID,
			CallType:       payload.CallType,
			Ciphertext:     env.Ciphertext,
		})); err != nil {
			return err
		}
	}

	// Async + online-gated: triggers a call:incoming push notification
	// for the callee IF their PRIMARY (mobile) device is offline. Zero
	// hot-path cost (the presence lookup + Kafka publish happen on the
	// AsyncRunner pool); failures are logged + swallowed inside the
	// processor and never affect the call flow. Same contract as
	// DIRECT_MESSAGE_SEND's notification.Process.
	h.notification.Process(
		ctx,
		payload.CalleeID,
		callerUserID,
		session.DeviceID,
		callRoomID,
		string(payload.CallType),
		string(payload.ChatType),
	)

	slog.Info("call:start ringing", "socket_id", socketID, "call_room_id", callRoomID, "caller_id", callerUserID, "callee_id", payload.CalleeID)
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
