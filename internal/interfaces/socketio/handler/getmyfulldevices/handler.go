// Package getmyfulldevices is the Socket.IO event handler for
// GET_MY_FULL_DEVICES — the ADMIN-ONLY companion of GET_MY_DEVICES
// that returns the connected user's OTHER devices with FULL
// metadata objects (not just IDs).
//
// Authorization model:
//
//   - Authenticated session required (gated by the global Use
//     middleware in handler.Install — same as every other post-
//     IDENTIFY event).
//   - "admin" role required (gated INLINE here, FIRST, before any
//     Redis or gRPC work). Non-admin → emit ACCESS_DENIED with the
//     standard empty-data envelope; no detail leakage.
//
// Roles come from the AUTHENTICATED SESSION
// (socketsession.UserSessionData.Roles), never from a client
// payload. The payload is ignored (the event carries none); a
// client that smuggled an "isAdmin" field could not get through
// because the check reads exclusively from the session.
//
// Cache orchestration (EXISTS → on-miss gRPC hydrate → re-EXISTS
// → HGETALL → parse → exclude current) lives ENTIRELY in
// userdevicequery.UserDeviceQueryService. This handler does no
// Redis, no gRPC, no parsing — just session, admin check, service
// call, emit.
package getmyfulldevices

import (
	"context"
	"slices"

	"github.com/zishang520/socket.io/v2/socket"

	"socket-gateway-service/internal/application/port"
	"socket-gateway-service/internal/application/response"
	"socket-gateway-service/internal/application/service/userdevicequery"
	"socket-gateway-service/internal/application/socketsession"
	"socket-gateway-service/internal/domain/event"
	domainsocketio "socket-gateway-service/internal/domain/socketio"
	"socket-gateway-service/internal/domain/userdevice"
	socketiohandler "socket-gateway-service/internal/interfaces/socketio/handler"
	"socket-gateway-service/pkg/logger"
)

// roleAdmin is the role value the auth-issuing service writes for
// admin sessions. Match the producer's contract bit-for-bit; do not
// "fix" the literal without a coordinated cross-service change.
const roleAdmin = "admin"

// AckData is the wire shape of GET_MY_FULL_DEVICES_ACK's data
// block. Empty array is a valid response (cache miss + gRPC
// failure, or single-device admin). The response distinguishes
// "no devices" only by length — not by a separate event.
type AckData struct {
	Devices []userdevice.UserDeviceInfo `json:"devices"`
}

// Handler implements socketiohandler.Registrar for GET_MY_FULL_DEVICES.
type Handler struct {
	query    userdevicequery.UserDeviceQueryService
	emit     port.Emitter
	errors   domainsocketio.SocketErrorResponder
	sessions socketsession.SocketSessionStore
}

// NewHandler wires the handler.
func NewHandler(
	query userdevicequery.UserDeviceQueryService,
	emit port.Emitter,
	errors domainsocketio.SocketErrorResponder,
	sessions socketsession.SocketSessionStore,
) *Handler {
	return &Handler{query: query, emit: emit, errors: errors, sessions: sessions}
}

// Event returns the event-name constant this handler binds to.
func (Handler) Event() string { return event.GetMyFullDevices }

// Bind installs the listener on s. WithErrorRecovery translates a
// panic / non-nil return into INTERNAL_SERVER_ERROR.
//
// args are accepted (Socket.IO contract) but intentionally ignored
// — the event carries no payload. Adding payload-derived state
// would risk reading auth fields from the client.
func (h *Handler) Bind(s *socket.Socket) {
	socketID := string(s.Id())
	wrapped := socketiohandler.WithErrorRecovery(h.handle, h.errors, h.Event())
	s.On(h.Event(), func(args ...any) {
		_ = wrapped(context.Background(), socketID, args)
	})
}

// handle runs the strict flow:
//
//  1. Session lookup (defensive — auth middleware should have
//     gated this).
//  2. Admin role gate (FIRST, before any Redis/gRPC work).
//  3. Delegate to UserDeviceQueryService.GetOtherUserDevices
//     (full metadata, excluding the current device — exclusion in
//     the thin wrapper, not the core method).
//  4. Emit ACK.
//
// Returns nil for every handled outcome; returns non-nil only for
// genuinely unexpected failures (Redis transport down) so
// WithErrorRecovery emits INTERNAL_SERVER_ERROR.
func (h *Handler) handle(ctx context.Context, socketID string, _ []any) error {
	// (1) Session check.
	session, ok := h.sessions.Get(socketID)
	if !ok {
		return nil
	}
	if session.UserID == "" || session.DeviceID == "" {
		logger.Warn("get-my-full-devices: malformed session (missing userId or deviceId)",
			"socket_id", socketID)
		_ = h.errors.EmitInternalError(ctx, socketID)
		return nil
	}

	// (2) Admin gate. FIRST — before any cache/gRPC work. The
	// authorization decision must be cheap and side-effect free so
	// (a) non-admin requests do zero downstream work and (b)
	// admin-vs-non-admin paths do not differ in timing in a way
	// that leaks role information. Roles read from the
	// authenticated session only.
	//
	// The denial log records the FACT of denial + the userId; it
	// MUST NOT log the actual roles list (RBAC structure can be
	// sensitive).
	if !hasAdminRole(session.Roles) {
		logger.Warn("get-my-full-devices: access denied (non-admin)",
			"user_id", session.UserID)
		_ = h.errors.EmitAccessDenied(ctx, socketID)
		return nil
	}

	// (3) Delegate to the service — full objects, current device
	// excluded. Exclusion lives in the GetOtherUserDevices wrapper,
	// NOT in the core GetUserDevices (which is reusable +
	// exclusion-agnostic).
	devices, err := h.query.GetOtherUserDevices(ctx, session.UserID, session.DeviceID)
	if err != nil {
		// Redis transport failure — propagate so WithErrorRecovery
		// emits INTERNAL_SERVER_ERROR. gRPC failures + empty users
		// already resolve to [] inside the service.
		return err
	}
	if devices == nil {
		devices = []userdevice.UserDeviceInfo{}
	}

	logger.Info("get-my-full-devices: ack",
		"user_id", session.UserID,
		"excluded_device_id", session.DeviceID,
		"device_count", len(devices))

	// (4) ACK on the standardized "message" channel. Same envelope
	// shape as every other server→client frame.
	ack := response.Success(event.GetMyFullDevicesAck, AckData{Devices: devices})
	if err := h.emit.EmitToSocket(ctx, socketID, ack); err != nil {
		// Socket dropped mid-flow. Log + swallow.
		logger.Warn("get-my-full-devices: ack emit failed",
			"socket_id", socketID, "user_id", session.UserID, "err", err)
	}
	return nil
}

// hasAdminRole reports whether roles contains the admin literal.
// Case-sensitive direct equality — roles are an opaque cross-
// service contract. Inline + small on purpose: this is the only
// admin-gated event today; if a third event needs the check,
// promote to a socketsession-level helper.
func hasAdminRole(roles []string) bool {
	return slices.Contains(roles, roleAdmin)
}
