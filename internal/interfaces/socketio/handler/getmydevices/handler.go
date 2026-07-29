// Package getmydevices is the Socket.IO event handler for
// GET_MY_DEVICES — the client's "list my other registered devices"
// request after IDENTIFY.
//
// Pure read-through over the per-user device HASH cache. The
// orchestration (EXISTS → on miss, gRPC hydrate → re-EXISTS → HGETALL
// → exclude current device) lives in the reusable
// UserDeviceQueryService; this handler is the transport adapter.
//
// Auth: the global Use middleware in handler.Install gates this
// event behind a valid stored session. userID / deviceID are read
// from SocketSessionStore (never from client payload — there is no
// client payload).
//
// Failure semantics:
//   - Best-effort cache miss / gRPC failure / zero-device user →
//     GET_MY_DEVICES_ACK with {"devices": []}. NOT an error.
//   - Unexpected Redis failure → returned to the WithErrorRecovery
//     wrapper, which emits INTERNAL_SERVER_ERROR.
package getmydevices

import (
	"context"
	"log/slog"

	"github.com/matfagroup/otelkit/wskit"
	"github.com/zishang520/socket.io/v2/socket"

	"socket-gateway-service/internal/application/response"
	"socket-gateway-service/internal/application/routing/dispatcher"
	"socket-gateway-service/internal/application/service/userdevicequery"
	"socket-gateway-service/internal/application/socketsession"
	"socket-gateway-service/internal/domain/event"
	domainsocketio "socket-gateway-service/internal/domain/socketio"
	socketiohandler "socket-gateway-service/internal/interfaces/socketio/handler"
)

// AckData is the wire shape of GET_MY_DEVICES_ACK's data block.
// Empty array is a valid (and common) response — it is the
// best-effort signal for cache miss + gRPC failure, gRPC failure,
// or zero-device user. ACK envelope (built via response.Success)
// wraps this in the standard {event, status, data} shape used by
// every other server→client frame.
type AckData struct {
	Devices []string `json:"devices"`
}

// Handler implements socketiohandler.Registrar for GET_MY_DEVICES.
type Handler struct {
	query    userdevicequery.UserDeviceQueryService
	dispatch dispatcher.Dispatcher
	errors   domainsocketio.SocketErrorResponder
	sessions socketsession.SocketSessionStore
}

// NewHandler wires the handler.
func NewHandler(
	query userdevicequery.UserDeviceQueryService,
	dispatch dispatcher.Dispatcher,
	errors domainsocketio.SocketErrorResponder,
	sessions socketsession.SocketSessionStore,
) *Handler {
	return &Handler{query: query, dispatch: dispatch, errors: errors, sessions: sessions}
}

// Event returns the event-name constant this handler binds to.
func (Handler) Event() string { return event.GetMyDevices }

// Bind installs the listener on s. The inner handle() is wrapped by
// WithErrorRecovery so any panic or unexpected non-nil return
// translates into an INTERNAL_SERVER_ERROR emit to the originating
// socket.
//
// The inbound event carries no payload — args are intentionally
// ignored. Adding a payload schema later would mean (a) reading from
// the client and (b) violating the "userId/deviceId from session, not
// payload" rule; do not add one without revisiting both.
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

// handle reads the session, queries the user-device service for the
// OTHER device IDs, and emits the ACK. Returns nil for every handled
// outcome (success including empty-list, missing session, query
// success); returns non-nil only for genuinely unexpected failures
// (Redis transport down) so WithErrorRecovery emits
// INTERNAL_SERVER_ERROR.
func (h *Handler) handle(ctx context.Context, socketID string, _ []any) error {
	session, ok := h.sessions.Get(socketID)
	if !ok {
		// Auth middleware should already have rejected; defensive
		// silent return to avoid double-emitting ACCESS_DENIED.
		return nil
	}
	if session.UserID == "" || session.DeviceID == "" {
		// Defensive: the auth flow should populate both. If either
		// is empty, the session is malformed — log and surface as
		// INTERNAL_SERVER_ERROR via the wrapper.
		slog.Warn("get-my-devices: malformed session (missing userId or deviceId)",
			"socket_id", socketID)
		_ = h.errors.EmitInternalError(ctx, socketID)
		return nil
	}

	others, err := h.query.GetOtherUserDeviceIDs(ctx, session.UserID, session.DeviceID)
	if err != nil {
		// Redis transport failure — propagate. WithErrorRecovery
		// emits INTERNAL_SERVER_ERROR.
		return err
	}

	slog.Info("get-my-devices: ack",
		"user_id", session.UserID,
		"excluded_device_id", session.DeviceID,
		"device_count", len(others))

	if others == nil {
		// Marshal an empty array rather than null on the wire —
		// clients special-casing null would be unnecessary friction.
		others = []string{}
	}
	ack := response.Success(event.GetMyDevicesAck, AckData{Devices: others})
	if err := h.dispatch.EmitLocal(ctx, socketID, ack); err != nil {
		// Socket dropped mid-flow. Log + swallow: nothing actionable
		// here. WithErrorRecovery does not need to re-emit on a
		// vanished socket.
		slog.Warn("get-my-devices: ack emit failed",
			"socket_id", socketID, "user_id", session.UserID, "err", err)
	}
	return nil
}
