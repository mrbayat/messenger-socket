// Package syncdevicerequestbootstrap is the Socket.IO event handler
// for sync:device:request_bootstrap — a NEW web client's first-time
// bootstrap request (Bootstrap Sync — Phase 1).
//
// Transport-only responsibilities (SOLID-S): admin-device gate,
// payload decode + validation, delegate to the BootstrapService, and
// emit the result frame. ALL session-state logic (primary-device
// lookup, create-or-reuse, the atomic SET NX EX) lives in
// devicebootstrap.Service so Phase 2 extends the service, not this
// handler.
//
// Error policy:
//   - Client-fault (admin device, missing/invalid payload, device not
//     permitted to bootstrap) → emit a structured sync:error frame and
//     return nil (handled).
//   - Server-fault (Redis outage, etc.) → return the error so
//     WithErrorRecovery emits the cross-cutting INTERNAL_SERVER_ERROR.
//
// A raw error is NEVER thrown back to the client.
//
// Auth-gated like every inbound event after IDENTIFY (the global Use
// middleware gates non-IDENTIFY events behind a valid session).
package syncdevicerequestbootstrap

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/google/uuid"
	"github.com/matfagroup/otelkit/wskit"
	"github.com/zishang520/socket.io/v2/socket"

	"socket-gateway-service/internal/application/response"
	"socket-gateway-service/internal/application/routing/dispatcher"
	devicebootstrapsvc "socket-gateway-service/internal/application/service/devicebootstrap"
	"socket-gateway-service/internal/application/socketsession"
	"socket-gateway-service/internal/domain/event"
	domainsocketio "socket-gateway-service/internal/domain/socketio"
	socketiohandler "socket-gateway-service/internal/interfaces/socketio/handler"
)

// sync:error codes emitted on the client-fault path.
const (
	codeInvalidPayload      = "INVALID_PAYLOAD"
	codeAdminNotAllowed     = "ADMIN_NOT_ALLOWED"
	codeBootstrapNotAllowed = "BOOTSTRAP_NOT_ALLOWED"
)

// scopeModeRecentPerChat is the fixed sync-scope mode advertised in the
// Phase 3 primary-device notification. Frozen for this phase.
const scopeModeRecentPerChat = "recent_per_chat"

// ScopeLastMessageCount is the env-sourced sync-scope last-message
// count advertised to the primary device. A distinct type so Wire
// injects the configured value unambiguously; supplied by the
// composition root's provideBootstrapScopeLastMessageCount.
type ScopeLastMessageCount int

// requestBootstrapPayload is the inbound wire shape.
//
// Timestamp is a *int64 so a MISSING field (nil) is distinguishable
// from a legitimate zero — the spec requires the field to be present.
type requestBootstrapPayload struct {
	RequestID string `json:"requestId"`
	Timestamp *int64 `json:"timestamp"`
}

// bootstrapStartedData is the data block of the
// sync:device:bootstrap:started frame (rides inside the standard
// {event, status, data} envelope).
type bootstrapStartedData struct {
	RequestID      string `json:"requestId"`
	SessionID      string `json:"sessionId"`
	Status         string `json:"status"`
	PrimaryStatus  string `json:"primaryStatus"`
	NextBatchIndex int    `json:"nextBatchIndex"`
}

// syncErrorData is the data block of a sync:error frame: a single
// client-facing code, matching the sync subdomain's error contract.
type syncErrorData struct {
	Code string `json:"code"`
}

// bootstrapRequestedData is the data block of the
// sync:device:bootstrap:requested frame sent to the ONLINE primary
// (mobile) device. targetDeviceId is the REQUESTING web device — the
// device the eventual sync is for.
type bootstrapRequestedData struct {
	SessionID      string         `json:"sessionId"`
	TargetDeviceID string         `json:"targetDeviceId"`
	Status         string         `json:"status"`
	NextBatchIndex int            `json:"nextBatchIndex"`
	Timestamp      int64          `json:"timestamp"`
	Scope          bootstrapScope `json:"scope"`
}

// bootstrapScope describes the sync scope advertised to the primary
// device. Phase 3 fixes mode to "recent_per_chat"; lastMessageCount is
// env-configured.
type bootstrapScope struct {
	Mode             string `json:"mode"`
	LastMessageCount int    `json:"lastMessageCount"`
}

// Handler implements handler.Registrar for sync:device:request_bootstrap.
type Handler struct {
	dispatch         dispatcher.Dispatcher
	errors           domainsocketio.SocketErrorResponder
	sessions         socketsession.SocketSessionStore
	bootstrap        devicebootstrapsvc.BootstrapService
	lastMessageCount ScopeLastMessageCount
}

// NewHandler wires the handler.
func NewHandler(
	bootstrap devicebootstrapsvc.BootstrapService,
	dispatch dispatcher.Dispatcher,
	errors domainsocketio.SocketErrorResponder,
	sessions socketsession.SocketSessionStore,
	lastMessageCount ScopeLastMessageCount,
) *Handler {
	return &Handler{bootstrap: bootstrap, dispatch: dispatch, errors: errors, sessions: sessions, lastMessageCount: lastMessageCount}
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

// handle runs the Phase 1 flow:
//
//  1. Session lookup (defensive — auth middleware already gated it).
//  2. Reject admin devices — this flow is for normal user devices only.
//  3. Decode + validate the payload (requestId must be a UUID v7;
//     timestamp must be present).
//  4. Delegate to BootstrapService (primary-device lookup + idempotent
//     create-or-reuse of the Redis session + requesting-devices set).
//  5. Notify the ONLINE primary (mobile) device (Phase 3, best-effort).
//  6. Emit sync:device:bootstrap:started.
//
// Returns nil for every HANDLED outcome (success, admin reject, invalid
// payload, missing session). Non-nil is reserved for genuinely
// unexpected server-side failures so WithErrorRecovery emits
// INTERNAL_SERVER_ERROR.
func (h *Handler) handle(ctx context.Context, socketID string, args []any) error {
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

	// (3) Decode + validate. A decode failure or any missing/invalid
	// required field is INVALID_PAYLOAD — a client fault.
	payload, ok := decode(args)
	if !ok || !validPayload(payload) {
		h.emitError(ctx, socketID, codeInvalidPayload)
		return nil
	}

	// (4) Create or idempotently reuse the bootstrap session. Identity
	// comes from the authenticated session, never the client payload.
	sess, err := h.bootstrap.StartBootstrap(ctx, session.UserID, session.DeviceID)
	if err != nil {
		// Permission denied (the bootstrap-allow key is absent) is an
		// AUTHORIZATION reject, not a server fault → clean sync:error,
		// handled (mirrors the admin-not-allowed gate above).
		if errors.Is(err, devicebootstrapsvc.ErrBootstrapNotAllowed) {
			h.emitError(ctx, socketID, codeBootstrapNotAllowed)
			return nil
		}
		// Infrastructure failure — propagate so WithErrorRecovery
		// emits INTERNAL_SERVER_ERROR. sync:error is reserved for
		// client-fault outcomes only.
		return fmt.Errorf("sync request_bootstrap: %w", err)
	}

	// (5) Phase 3 — notify the user's primary (mobile) device if it is
	// online. Best-effort: a notify failure must never affect the web
	// client's started ack below.
	h.notifyPrimaryDevice(ctx, sess)

	// (6) Acknowledge with the initial bootstrap state.
	started := response.Success(event.SyncDeviceBootstrapStarted, bootstrapStartedData{
		RequestID:      payload.RequestID,
		SessionID:      sess.SessionID,
		Status:         sess.Status,
		PrimaryStatus:  sess.PrimaryStatus,
		NextBatchIndex: sess.NextBatchIndex,
	})
	if err := h.dispatch.EmitLocal(ctx, socketID, started); err != nil {
		// Socket dropped mid-flow — the session is already persisted;
		// a reconnect re-issues request_bootstrap and reuses it.
		slog.Warn("sync request_bootstrap: started emit failed",
			"socket_id", socketID, "user_id", session.UserID, "err", err)
	}
	return nil
}

// notifyPrimaryDevice emits sync:device:bootstrap:requested to the
// user's PRIMARY (mobile) device when it is online (Phase 3).
//
//   - Online gate: emit only when the resolved primary device is
//     online AND a primaryDeviceId is known. Offline/unknown is NOT an
//     error — skip silently; a later phase handles offline/push.
//   - Target: the PRIMARY device's UserDevice room (room.UserDevice for
//     the same user + primaryDeviceId) — never the requesting web
//     device. targetDeviceId in the payload IS the requesting web
//     device so the mobile knows which device the bootstrap is for.
//   - Best-effort: a notify failure is logged and swallowed; it must
//     not affect the web client's started ack.
func (h *Handler) notifyPrimaryDevice(ctx context.Context, sess devicebootstrapsvc.Session) {
	if sess.PrimaryStatus != devicebootstrapsvc.PrimaryOnline || sess.PrimaryDeviceID == "" {
		return
	}

	frame := response.Success(event.SyncDeviceBootstrapRequested, bootstrapRequestedData{
		SessionID:      sess.SessionID,
		TargetDeviceID: sess.DeviceID, // the requesting web device
		Status:         sess.Status,
		NextBatchIndex: sess.NextBatchIndex,
		Timestamp:      time.Now().UnixMilli(),
		Scope: bootstrapScope{
			Mode:             scopeModeRecentPerChat,
			LastMessageCount: int(h.lastMessageCount),
		},
	})
	if err := h.dispatch.RouteToDevice(ctx, sess.UserID, sess.PrimaryDeviceID, frame); err != nil {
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

// validPayload enforces the Phase 1 rules: requestId present AND a
// valid UUID v7; timestamp present (non-nil).
func validPayload(p requestBootstrapPayload) bool {
	if p.Timestamp == nil {
		return false
	}
	id, err := uuid.Parse(p.RequestID)
	if err != nil || id.Version() != 7 {
		return false
	}
	return true
}

// decode pulls args[0] and unmarshals it into the payload. Empty args
// is a decode failure (the event requires a body). Supports the JSON
// object, string, and []byte argument shapes the socket library may
// deliver — same flexible decode as the other inbound handlers.
func decode(args []any) (requestBootstrapPayload, bool) {
	var p requestBootstrapPayload
	if len(args) == 0 || args[0] == nil {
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
