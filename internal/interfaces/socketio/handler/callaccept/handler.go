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
//  4. Fetch the call state. Two access-failure branches COLLAPSE to
//     one CALL_NOTFOUND response (same { callRoomId } data) so call
//     existence / participant identity cannot be probed:
//     A. the call is missing (expired/ended/never created), OR
//     B. the call exists but the sender is NOT its callee.
//
//  5. Fetch the accepting user's TURN credentials via the media gRPC
//     CoturnConfig RPC.
//
//  6. Build the call config (parse the opaque urls string; base64 the
//     "username|password" credential), transition the call status
//     ringing → active, then emit CALL_ACCEPTED with IDENTICAL data to
//     BOTH the original caller's personal room (all the caller's
//     devices stop ringing) AND the accepting callee socket (only the
//     device that accepted receives the TURN credentials).
//
// Security: the TURN config is a call-scoped secret. It is emitted ONLY
// to the caller's personal room and the accepting socket — NEVER to the
// callee's personal room (which would leak credentials to the callee's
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

// Handler implements handler.Registrar for the inbound CALL_ACCEPT
// event. Stateless beyond its injected dependencies:
//
//   - validator — structural payload validation (fail → BAD_REQUEST)
//   - sessions  — per-socket authenticated identity (the accepting
//     user, who must be the call's callee)
//   - callState — Redis call-room read + status transition
//   - media     — media gRPC client (CoturnConfig for TURN credentials)
//   - emit      — room (caller) + single-socket (callee/notfound) emit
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

	// Branch A: call missing. Branch B: sender is not the callee.
	// BOTH collapse to the identical CALL_NOTFOUND response so neither
	// call existence nor participant identity can be probed. The
	// foreign-sender log records the FACT only — never callerId/
	// calleeId.
	if !found {
		logger.Info("call:accept not found (missing)", "socket_id", socketID, "user_id", userID, "call_room_id", callRoomID)
		_ = h.dispatch.EmitLocal(ctx, socketID, response.Success(event.CallNotFound, call.CallRoomRef{CallRoomID: callRoomID}))
		return nil
	}
	if callData.CalleeID != userID {
		logger.Warn("call:accept not found (sender is not the callee)", "socket_id", socketID, "user_id", userID, "call_room_id", callRoomID)
		_ = h.dispatch.EmitLocal(ctx, socketID, response.Success(event.CallNotFound, call.CallRoomRef{CallRoomID: callRoomID}))
		return nil
	}

	// Fetch the accepting user's TURN credentials. Failure aborts
	// (→ INTERNAL_SERVER_ERROR via the recovery wrapper) BEFORE any
	// status change or emit.
	coturn, err := h.media.CoturnConfig(ctx, &mediapb.CoturnConfigRequest{UserId: userID})
	if err != nil {
		return err
	}

	config := call.CallAcceptedConfig{
		URLs:       parseCoturnURLs(coturn.GetUrls()),
		Credential: buildCredential(coturn.GetUsername(), coturn.GetPassword()),
	}
	data := call.CallAcceptedData{CallRoomID: callRoomID, Config: config}

	// Transition ringing → active AFTER the parallel I/O succeeds and
	// BEFORE notifying anyone (so a late caller-side event reads the
	// correct terminal state).
	if err := h.callState.UpdateCallStatus(ctx, callRoomID, call.CallStatusActive); err != nil {
		return err
	}

	// Caller side: personal room (all the caller's devices stop ringing).
	if err := h.dispatch.RouteToUser(ctx, callData.CallerID, response.Success(event.CallAccepted, data)); err != nil {
		return err
	}
	// Callee side: ONLY the accepting socket (not the callee's personal
	// room — the TURN credentials must not reach non-accepting devices).
	if err := h.dispatch.EmitLocal(ctx, socketID, response.Success(event.CallAccepted, data)); err != nil {
		return err
	}

	logger.Info("call:accept both sides notified", "socket_id", socketID, "call_room_id", callRoomID, "caller_id", callData.CallerID, "callee_id", userID)
	return nil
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
