// Package callaccept contains the Socket.IO event handler for the
// inbound CALL_ACCEPT event — the callee accepts a call they received
// via CALL_INCOMING. The orchestration is:
//
//  1. Decode → BAD_REQUEST on failure.
//
//  2. Resolve the authenticated session. The auth middleware
//     guarantees an entry by the time this runs and already emitted
//     ACCESS_DENIED otherwise; the defensive !ok branch returns nil
//     silently (no double-emit).
//
//  3. Validate the payload → BAD_REQUEST on failure.
//
//  4. Fetch the call state. Access-failure branches COLLAPSE to one
//     CALL_NOTFOUND response (same { callRoomId } data) so call
//     existence / participant identity / terminal status cannot be
//     probed:
//     A. the call is missing (expired/never created), OR
//     B. the call exists but status is not pending|inprogress
//     (e.g. ended), OR
//     C. the call exists but the sender is NOT its callee.
//
//  5. DIRECT calls only — single-device accept via the atomic
//     ClaimDirectAccept (one Lua script on call:members, caller device
//     ignored):
//     - no receiver device → this device is recorded, continue;
//     - this device already in members → emit
//       call:already:accepted:by:this:device ({ callRoomId }),
//       no state change;
//     - another receiver device already in members → emit
//     call:already:accepted to this socket, no state change.
//     GROUP calls skip this gate so multiple receivers may accept.
//
//  6. Run two INDEPENDENT I/O operations concurrently (errgroup):
//     - the media gRPC CoturnConfig RPC (the accepting user's TURN
//     credentials), and
//     - transitioning call:room's status to inprogress.
//     If EITHER errors the whole flow aborts before any emit, and a
//     Direct claim is released so the client's retry can win again. A
//     Coturn failure may still leave the status written — benign,
//     because AllowsAccept() admits inprogress and the retry therefore
//     still passes the gate.
//
//  7. Build the call config (parse the opaque urls string; base64 the
//     "username|password" credential), record the accepting callee in
//     call:members (GROUP only — Direct was recorded by the claim),
//     then emit CALL_ACCEPTED to BOTH the original
//     caller's initiating device AND the accepting callee socket.
//     The callee-side EmitLocal also carries the per-device ciphertext
//     from CallSignalingData.Envelopes whose receiverDeviceID matches
//     the accepting session's deviceId, plus the caller's device id.
//     On a successful DIRECT accept, remaining envelope devices (still
//     ringing) receive call:accepted:by:another:device so they close
//     incoming UI without Reject/Cancel.
//
// Security: the TURN config is a call-scoped secret. It is emitted ONLY
// to the caller's initiating device and the accepting socket — NEVER to
// the callee's personal room (which would leak credentials to the callee's
// other, non-accepting devices). Coturn username/password/credential
// are never logged.
//
// Handler-recovery contract: handle() returns nil for ALL handled
// outcomes (success, decode/validation rejection, not-found). Non-nil
// is reserved for genuinely unexpected failures (gRPC / cache transport
// errors) which the WithErrorRecovery wrapper translates into a generic
// INTERNAL_SERVER_ERROR — Coturn internals never reach the client.
package callaccept

import (
	"context"
	"encoding/base64"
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

// Handler implements handler.Registrar for the inbound CALL_ACCEPT
// event. Stateless beyond its injected dependencies:
//
//   - validator — structural payload validation (fail → BAD_REQUEST)
//   - sessions  — per-socket authenticated identity (the accepting
//     user, who must be the call's callee)
//   - callState — Redis call-room read + AddCallMember
//   - media     — media gRPC client (CoturnConfig for TURN credentials)
//   - dispatch  — directed routing (caller device + local callee ACK)
//   - errors    — centralised SocketErrorResponder
type Handler struct {
	validator call.AcceptCallValidator
	sessions  socketsession.SocketSessionStore
	callState call.CallStateStore
	media     port.MediaClient
	dispatch  dispatcher.Dispatcher
	errors    domainsocketio.SocketErrorResponder
}

// NewHandler wires the handler from its dependencies.
func NewHandler(
	validator call.AcceptCallValidator,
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

// Event returns the event-name constant this handler binds to (the
// inbound CALL_ACCEPT; the outbound CALL_ACCEPTED reuses a distinct
// name and is emitted via the response envelope, not this listener).
func (Handler) Event() string { return event.CallAccept }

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

	// The call room must exist; a miss emits the categorical
	// CALL_NOTFOUND. Any other error is a cache transport failure.
	callData, err := h.callState.RequireCall(ctx, callRoomID)
	if err != nil {
		slog.Warn("call:accept not found", "socket_id", socketID, "user_id", userID, "call_room_id", callRoomID, "error", err.Error())
		_ = h.dispatch.EmitLocal(ctx, socketID, response.Success(event.CallNotFound, call.CallRoomRef{CallRoomID: callRoomID}))
		return nil
	}

	// Status gate: accept is only valid while the call is pending or
	// inprogress. An ended (or unknown) status collapses to the same
	// CALL_NOTFOUND as a missing room — no distinct "already ended"
	// signal that would leak call lifecycle to the client.
	if !callData.Status.AllowsAccept() {
		slog.Warn("call:accept rejected; status not accept-able",
			"socket_id", socketID,
			"user_id", userID,
			"call_room_id", callRoomID,
			"status", string(callData.Status),
		)
		_ = h.dispatch.EmitLocal(ctx, socketID, response.Success(event.CallNotFound, call.CallRoomRef{CallRoomID: callRoomID}))
		return nil
	}

	// Direct calls: only one of the callee's devices may accept. The
	// claim is atomic and happens BEFORE the media RPC, so a concurrent
	// accept from a sibling device cannot slip in between check and write.
	// Group calls skip this — multiple receivers may accept/join.
	direct := callData.ChatType == call.ChatTypeDirect
	if direct {
		blocked, gErr := h.claimDirectAccept(ctx, socketID, session.DeviceID, userID, callRoomID, callData)
		if gErr != nil {
			return gErr
		}
		if blocked {
			return nil
		}
	}

	// Independent I/O in parallel: fetch the accepting device's TURN
	// credentials AND transition the call to inprogress. The two touch
	// different backends (media gRPC, call:room) so they cannot
	// interfere. Either failure aborts (→ INTERNAL_SERVER_ERROR via the
	// recovery wrapper) BEFORE any member record or emit.
	//
	// Running the status write alongside — rather than after — the RPC
	// means a Coturn failure can leave the call marked inprogress even
	// though the accept did not complete. That partial state is
	// deliberately benign: AllowsAccept() admits inprogress, so the
	// client's CALL_ACCEPT retry still passes the gate.
	var coturn *mediapb.CoturnConfigResponse
	g, gctx := errgroup.WithContext(ctx)
	g.Go(func() error {
		resp, cErr := h.media.CoturnConfig(gctx, &mediapb.CoturnConfigRequest{DeviceId: session.DeviceID})
		if cErr != nil {
			return cErr
		}
		coturn = resp
		return nil
	})
	g.Go(func() error {
		return h.callState.UpdateCallStatus(gctx, callRoomID, call.CallStatusInProgress)
	})
	if err := g.Wait(); err != nil {
		if direct {
			// Release the claim so this device's retry is not answered
			// with call:already:accepted:by:this:device.
			h.releaseDirectClaim(ctx, socketID, callRoomID, session.DeviceID)
		}
		return err
	}

	config := call.CallAcceptedConfig{
		URLs:       parseCoturnURLs(coturn.GetUrls()),
		Credential: buildCredential(coturn.GetUsername(), coturn.GetPassword()),
	}

	// Direct accepts were recorded by the claim.
	if !direct {
		if err := h.callState.AddCallMember(ctx, callRoomID, session.DeviceID, userID); err != nil {
			return err
		}
	}

	data := call.CallAcceptedData{CallRoomID: callRoomID, Config: config}

	// Caller side: only the device that initiated the call (no
	// ciphertext — envelopes are callee-device keyed).
	if err := h.dispatch.RouteToDevice(ctx, callData.CallerID, callData.CallerDeviceID, response.Success(event.CallAccepted, data)); err != nil {
		return err
	}
	// Callee side: ONLY the accepting socket (not the callee's personal
	// room — the TURN credentials must not reach non-accepting devices).
	// Ciphertext is the envelope entry whose receiverDeviceID matches
	// the accepting session's deviceId. CallerDeviceID is the initiating
	// caller's device — callee-only, same omitempty pattern as Ciphertext.
	data.Ciphertext = ciphertextForDevice(callData.Envelopes, session.DeviceID)
	data.CallerDeviceID = callData.CallerDeviceID
	if err := h.dispatch.EmitLocal(ctx, socketID, response.Success(event.CallAccepted, data)); err != nil {
		return err
	}

	if callData.ChatType == call.ChatTypeDirect {
		h.notifyOtherCalleeDevices(ctx, socketID, callRoomID, session.DeviceID, callData)
	}

	slog.Info("call:accept both sides notified", "socket_id", socketID, "call_room_id", callRoomID, "caller_id", callData.CallerID, "callee_id", userID)
	return nil
}

// claimDirectAccept applies the Direct-call rule that the first callee
// device to accept wins, via the atomic ClaimDirectAccept. Returns
// blocked=true when the accept must not continue (the matching client
// event has already been emitted). A non-nil error is a cache transport
// failure.
func (h *Handler) claimDirectAccept(
	ctx context.Context,
	socketID, sessionDeviceID, userID, callRoomID string,
	callData call.CallSignalingData,
) (bool, error) {
	claim, err := h.callState.ClaimDirectAccept(ctx, callRoomID, callData.CallerDeviceID, sessionDeviceID, userID)
	if err != nil {
		return false, err
	}
	switch claim {
	case call.DirectAcceptAlreadyThisDevice:
		slog.Warn("call:accept rejected; already accepted by this device",
			"socket_id", socketID,
			"call_room_id", callRoomID,
			"device_id", sessionDeviceID,
		)
		_ = h.dispatch.EmitLocal(ctx, socketID, response.Success(event.CallAlreadyAcceptedByThisDevice, call.CallRoomRef{CallRoomID: callRoomID}))
		return true, nil
	case call.DirectAcceptAlreadyOtherDevice:
		slog.Info("call:accept rejected; already accepted by another device",
			"socket_id", socketID,
			"call_room_id", callRoomID,
			"device_id", sessionDeviceID,
		)
		_ = h.dispatch.EmitLocal(ctx, socketID, response.Success(event.CallAlreadyAccepted, call.CallRoomRef{CallRoomID: callRoomID}))
		return true, nil
	default:
		return false, nil
	}
}

// releaseDirectClaim undoes a Direct claim after the accept failed.
// Best-effort: a failure is logged and the original error still
// propagates. Runs detached from ctx cancellation so an aborted request
// still releases.
func (h *Handler) releaseDirectClaim(ctx context.Context, socketID, callRoomID, deviceID string) {
	if err := h.callState.RemoveCallMember(context.WithoutCancel(ctx), callRoomID, deviceID); err != nil {
		slog.Warn("call:accept: release direct claim failed",
			"socket_id", socketID,
			"call_room_id", callRoomID,
			"device_id", deviceID,
			"error", err.Error(),
		)
	}
}

// notifyOtherCalleeDevices tells remaining ringing callee devices that
// this Direct call was accepted on another of their devices. Per-target
// routing failures are logged and do not fail the accept. The accepting
// device and empty receiverDeviceIDs are skipped. Recipients must close
// incoming UI and must not Reject/Cancel — the call is live.
func (h *Handler) notifyOtherCalleeDevices(
	ctx context.Context,
	socketID, callRoomID, acceptingDeviceID string,
	callData call.CallSignalingData,
) {
	msg := response.Success(event.CallAcceptedByAnotherDevice, call.CallRoomRef{CallRoomID: callRoomID})
	for _, env := range callData.Envelopes {
		if env.ReceiverDeviceID == "" || env.ReceiverDeviceID == acceptingDeviceID {
			continue
		}
		if err := h.dispatch.RouteToDevice(ctx, callData.CalleeID, env.ReceiverDeviceID, msg); err != nil {
			slog.Warn("call:accept: notify other callee device failed; continuing",
				"socket_id", socketID,
				"call_room_id", callRoomID,
				"callee_id", callData.CalleeID,
				"receiver_device_id", env.ReceiverDeviceID,
				"error", err.Error(),
			)
		}
	}
}

// ciphertextForDevice returns the ciphertext from envelopes whose
// receiverDeviceID equals deviceID. Empty string when no match —
// omitempty then keeps the field off the wire.
func ciphertextForDevice(envelopes []call.CallStartEnvelope, deviceID string) string {
	for _, env := range envelopes {
		if env.ReceiverDeviceID == deviceID {
			return env.Ciphertext
		}
	}
	return ""
}

// buildCredential encodes the Coturn credential as
// base64("username|password") over UTF-8 bytes. Go strings are already
// UTF-8, so []byte(...) IS the UTF-8 encoding. Standard base64 with
// padding.
func buildCredential(username, password string) string {
	return base64.StdEncoding.EncodeToString([]byte(username + "|" + password))
}

// parseCoturnURLs tolerates either shape the media service may put in
// the opaque urls string: a JSON array of URL strings, or a single
// plain URL. A JSON array of strings is returned as-is; anything else
// (plain string, non-array JSON, malformed JSON) becomes a single-
// element slice so the client always receives a non-empty url list.
func parseCoturnURLs(raw string) []string {
	if raw == "" {
		return []string{}
	}
	var arr []string
	if err := json.Unmarshal([]byte(raw), &arr); err == nil {
		return arr
	}
	return []string{raw}
}

// decode pulls the first event argument out of Socket.IO's variadic
// args and unmarshals it into the DTO. Supports JSON objects or
// JSON.stringify (string / []byte). Returns false on any decode
// failure so the caller surfaces a single structural BAD_REQUEST.
func decode(args []any) (call.AcceptCallPayload, bool) {
	var p call.AcceptCallPayload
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
