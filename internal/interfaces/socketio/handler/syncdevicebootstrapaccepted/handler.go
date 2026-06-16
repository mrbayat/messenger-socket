// Package syncdevicebootstrapaccepted is the Socket.IO event handler
// for sync:device:bootstrap:accepted — the PRIMARY (mobile) device's
// acceptance of a bootstrap request (Bootstrap Sync — Phase 4).
//
// This is a SERVER-SIDE STATE TRANSITION ONLY: it advances the
// bootstrap session pending → in_progress via the BootstrapService.
// The flow is FULLY SILENT — no ack, no error, no event is emitted to
// any client on any path (success, validation failure, or infra
// failure). Every rejection is logged and returns nil.
//
// Transport responsibilities only: decode + presence-validate the
// payload, read the CALLER's deviceId from the authenticated socket
// session (never the payload), and delegate. All authorization and the
// pending-only / idempotency rules live in BootstrapService.
//
// Auth-gated like every inbound event after IDENTIFY.
package syncdevicebootstrapaccepted

import (
	"context"
	"encoding/json"

	"github.com/zishang520/socket.io/v2/socket"

	devicebootstrapsvc "socket-gateway-service/internal/application/service/devicebootstrap"
	"socket-gateway-service/internal/application/socketsession"
	"socket-gateway-service/internal/domain/event"
	domainsocketio "socket-gateway-service/internal/domain/socketio"
	socketiohandler "socket-gateway-service/internal/interfaces/socketio/handler"
	"socket-gateway-service/pkg/logger"
)

// acceptedPayload is the inbound wire shape. Both fields are required.
type acceptedPayload struct {
	SessionID      string `json:"sessionId"`
	TargetDeviceID string `json:"targetDeviceId"`
}

// Handler implements handler.Registrar for sync:device:bootstrap:accepted.
type Handler struct {
	bootstrap devicebootstrapsvc.BootstrapService
	errors    domainsocketio.SocketErrorResponder
	sessions  socketsession.SocketSessionStore
}

// NewHandler wires the handler. errors is used only by the
// WithErrorRecovery wrapper for panic safety; this handler never emits
// a business-level frame.
func NewHandler(
	bootstrap devicebootstrapsvc.BootstrapService,
	errors domainsocketio.SocketErrorResponder,
	sessions socketsession.SocketSessionStore,
) *Handler {
	return &Handler{bootstrap: bootstrap, errors: errors, sessions: sessions}
}

// Event returns the event-name constant this handler binds to.
func (Handler) Event() string { return event.SyncDeviceBootstrapAccepted }

// Bind installs the listener on s. WithErrorRecovery is kept for panic
// safety / consistency with every other handler; the normal paths all
// return nil so no frame is ever emitted on this silent flow.
func (h *Handler) Bind(s *socket.Socket) {
	socketID := string(s.Id())
	wrapped := socketiohandler.WithErrorRecovery(h.handle, h.errors, h.Event())
	s.On(h.Event(), func(args ...any) {
		_ = wrapped(context.Background(), socketID, args)
	})
}

// handle decodes the payload, resolves the caller's authenticated
// device, and delegates the transition. Returns nil on EVERY outcome —
// invalid payload, missing session, and infra failure are all logged
// and swallowed (silent flow, no client emit).
func (h *Handler) handle(ctx context.Context, socketID string, args []any) error {
	payload, ok := decode(args)
	if !ok || payload.SessionID == "" || payload.TargetDeviceID == "" {
		// Silent flow: malformed / missing required fields → log + return.
		// No sync:error, no ack.
		logger.Warn("sync bootstrap:accepted: invalid payload; ignoring",
			"socket_id", socketID)
		return nil
	}

	session, ok := h.sessions.Get(socketID)
	if !ok {
		// Auth middleware should have gated this; defensive silent return.
		return nil
	}

	// The caller's deviceId comes from the AUTHENTICATED socket session,
	// never the payload — the service enforces caller == primaryDeviceId.
	if err := h.bootstrap.AcceptBootstrap(ctx, payload.SessionID, payload.TargetDeviceID, session.DeviceID); err != nil {
		// Silent flow: infra failures are logged, never emitted.
		logger.Warn("sync bootstrap:accepted: accept failed",
			"socket_id", socketID, "target_device_id", payload.TargetDeviceID, "err", err)
	}
	return nil
}

// decode pulls args[0] and unmarshals it into the payload. Empty args
// is a decode failure. Supports the JSON object, string, and []byte
// argument shapes the socket library may deliver — same flexible decode
// as the other inbound handlers.
func decode(args []any) (acceptedPayload, bool) {
	var p acceptedPayload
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
