// Package syncdevicerequestbootstrap is the Socket.IO event handler
// for sync:device:request_bootstrap — a NEW web client's first-time
// bootstrap request (Bootstrap Sync — Phase 1).
//
// Transport-only responsibilities (SOLID-S): admin-device gate,
// delegate to port.DeviceSyncClient, and emit the result frame. ALL
// session-state logic (primary-device lookup, create-or-reuse) lives in
// device-sync-service. The scope, bootstrap timeout and notify timestamp
// advertised to clients come from the gateway's own config, never from
// the service response.
//
// Error policy:
//   - Client-fault (admin device, device not permitted to bootstrap,
//     primary device offline) → emit a structured sync:error frame and
//     return nil (handled).
//   - Anything else (transport failure, validation error) → return the
//     error so WithErrorRecovery emits the cross-cutting
//     INTERNAL_SERVER_ERROR. The service's error text never reaches
//     the client.
//
// A raw error is NEVER thrown back to the client.
//
// Auth-gated like every inbound event after IDENTIFY (the global Use
// middleware gates non-IDENTIFY events behind a valid session).
package syncdevicerequestbootstrap

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/matfagroup/otelkit/wskit"
	"github.com/zishang520/socket.io/v2/socket"

	"socket-gateway-service/internal/application/port"
	"socket-gateway-service/internal/application/response"
	"socket-gateway-service/internal/application/routing/dispatcher"
	"socket-gateway-service/internal/application/socketsession"
	"socket-gateway-service/internal/domain/devicesync"
	"socket-gateway-service/internal/domain/event"
	domainsocketio "socket-gateway-service/internal/domain/socketio"
	socketiohandler "socket-gateway-service/internal/interfaces/socketio/handler"
)

// sync:error codes emitted on the client-fault path.
const (
	codeAdminNotAllowed      = "ADMIN_NOT_ALLOWED"
	codeBootstrapNotAllowed  = "BOOTSTRAP_NOT_ALLOWED"
	codePrimaryDeviceOffline = "PRIMARY_DEVICE_OFFLINE"
)

// scopeModeRecentPerChat is the fixed sync-scope mode advertised in the
// primary-device notification.
const scopeModeRecentPerChat = "recent_per_chat"

// Handler implements handler.Registrar for sync:device:request_bootstrap.
type Handler struct {
	dispatch         dispatcher.Dispatcher
	errors           domainsocketio.SocketErrorResponder
	sessions         socketsession.SocketSessionStore
	deviceSync       port.DeviceSyncClient
	lastMessageCount ScopeLastMessageCount
	timeout          BootstrapTimeout
}

// NewHandler wires the handler.
func NewHandler(
	deviceSync port.DeviceSyncClient,
	dispatch dispatcher.Dispatcher,
	errors domainsocketio.SocketErrorResponder,
	sessions socketsession.SocketSessionStore,
	lastMessageCount ScopeLastMessageCount,
	timeout BootstrapTimeout,
) *Handler {
	return &Handler{
		deviceSync:       deviceSync,
		dispatch:         dispatch,
		errors:           errors,
		sessions:         sessions,
		lastMessageCount: lastMessageCount,
		timeout:          timeout,
	}
}

// Event returns the event-name constant this handler binds to.
func (Handler) Event() string { return event.SyncDeviceRequestBootstrap }

// Bind installs the listener on s. WithErrorRecovery translates a
// panic / unexpected non-nil return into INTERNAL_SERVER_ERROR.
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

// handle runs the request_bootstrap flow:
//
//  1. Session lookup (defensive — auth middleware already gated it).
//  2. Reject admin devices — this flow is for normal user devices only.
//  3. Delegate to DeviceSyncClient (primary-device lookup + idempotent
//     create-or-reuse of the session).
//  4. Notify the user's devices with sync:device:bootstrap:requested
//     (best-effort).
//  5. Emit sync:device:bootstrap:started.
//
// Returns nil for every HANDLED outcome (success, admin reject, missing
// session, service-side client-fault). Non-nil is reserved for
// genuinely unexpected failures so WithErrorRecovery emits
// INTERNAL_SERVER_ERROR.
func (h *Handler) handle(ctx context.Context, socketID string, _ []any) error {
	// (1) Session check.
	session, ok := h.sessions.Get(socketID)
	if !ok {
		// Auth middleware should have rejected already; silent return
		// avoids a double error emit.
		return nil
	}

	// (2) Admin gate. Bootstrap is intended ONLY for normal user
	// (web) devices; an admin/primary device must not bootstrap.
	if socketsession.IsMobile(session.Role) {
		h.emitError(ctx, socketID, codeAdminNotAllowed)
		return nil
	}

	// (3) Create or idempotently reuse the bootstrap session. Identity
	// comes from the authenticated session, never a client payload.
	resp, err := h.deviceSync.RequestBootstrap(ctx, devicesync.RequestBootstrapRequest{
		UserID:   session.UserID,
		DeviceID: session.DeviceID,
		IsMobile: false,
	})
	if err != nil {
		if code, handled := clientFaultCode(err); handled {
			h.emitError(ctx, socketID, code)
			return nil
		}
		// Infrastructure failure or unexpected validation error —
		// propagate so WithErrorRecovery emits INTERNAL_SERVER_ERROR.
		// sync:error is reserved for client-fault outcomes only.
		return fmt.Errorf("sync request_bootstrap: %w", err)
	}
	sess := resp.Session

	// (4) Notify the user's devices. Best-effort: a notify failure must
	// never affect the web client's started ack below.
	h.notifyPrimaryDevice(ctx, sess)

	// (5) Acknowledge with the initial bootstrap state.
	started := response.Success(event.SyncDeviceBootstrapStarted, bootstrapStartedData{
		SessionID:        sess.SessionID,
		Status:           sess.Status,
		PrimaryDeviceID:  sess.PrimaryDeviceID,
		PrimaryStatus:    sess.PrimaryStatus,
		NextBatchIndex:   int(sess.NextBatchIndex),
		BootstrapTimeout: int(h.timeout),
	})
	if err := h.dispatch.EmitLocal(ctx, socketID, started); err != nil {
		// Socket dropped mid-flow — the session is already persisted;
		// a reconnect re-issues request_bootstrap and reuses it.
		slog.Warn("sync request_bootstrap: started emit failed",
			"socket_id", socketID, "user_id", session.UserID, "err", err)
	}
	return nil
}

// clientFaultCode maps a service rejection that the client may act on
// to its sync:error code.
func clientFaultCode(err error) (string, bool) {
	switch {
	case errors.Is(err, devicesync.ErrBootstrapNotAllowed):
		return codeBootstrapNotAllowed, true
	case errors.Is(err, devicesync.ErrAdminNotAllowed):
		return codeAdminNotAllowed, true
	case errors.Is(err, devicesync.ErrPrimaryDeviceOffline):
		return codePrimaryDeviceOffline, true
	default:
		return "", false
	}
}

// notifyPrimaryDevice emits sync:device:bootstrap:requested to every
// live session of the user. targetDeviceId in the payload IS the
// requesting web device so the primary knows which device the
// bootstrap is for. A notify failure is logged and swallowed; it must
// not affect the web client's started ack.
func (h *Handler) notifyPrimaryDevice(ctx context.Context, sess devicesync.Session) {
	frame := response.Success(event.SyncDeviceBootstrapRequested, bootstrapRequestedData{
		SessionID:      sess.SessionID,
		TargetDeviceID: sess.DeviceID, // the requesting web device
		Status:         sess.Status,
		NextBatchIndex: int(sess.NextBatchIndex),
		Timestamp:      time.Now().UnixMilli(),
		Scope: bootstrapScope{
			Mode:             scopeModeRecentPerChat,
			LastMessageCount: int(h.lastMessageCount),
		},
	})

	if err := h.dispatch.RouteToUser(ctx, sess.UserID, frame); err != nil {
		slog.Warn("sync request_bootstrap: notify primary device failed (best-effort)",
			"session_id", sess.SessionID,
			"primary_device_id", sess.PrimaryDeviceID,
			"err", err)
	}
}

// emitError sends a structured sync:error frame ({event, status,
// data:{code}}) and logs + swallows any emit failure.
func (h *Handler) emitError(ctx context.Context, socketID, code string) {
	frame := response.Error(event.SyncError, syncErrorData{Code: code})
	if err := h.dispatch.EmitLocal(ctx, socketID, frame); err != nil {
		slog.Warn("sync request_bootstrap: error emit failed",
			"socket_id", socketID, "code", code, "err", err)
	}
}
