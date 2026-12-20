// Package syncdevicebootstrapcompleted is the Socket.IO event handler for
// sync:device:bootstrap:completed — the requesting web device's signal that
// it has finished consuming the bootstrap transfer.
//
// Session-state transition lives in device-sync-service (reached through
// port.DeviceSyncClient). This handler is transport-only: decode + validate
// the payload, reject admin devices, call CompleteBootstrap, and emit
// cancelled / sync:error only on rejection. A successful complete (including
// an already-completed replay) emits nothing.
//
// Error policy:
//   - Client-fault (bad shape, admin device, missing/mismatched session,
//     wrong status) → emit sync:error or cancelled and return nil.
//   - Anything else (transport failure) → emit cancelled and return the
//     error so WithErrorRecovery emits INTERNAL_SERVER_ERROR.
//
// Auth-gated like every inbound event after IDENTIFY.
package syncdevicebootstrapcompleted

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"

	"github.com/matfagroup/otelkit/wskit"
	"github.com/zishang520/socket.io/v2/socket"

	"socket-gateway-service/internal/application/port"
	"socket-gateway-service/internal/application/response"
	"socket-gateway-service/internal/application/routing/dispatcher"
	"socket-gateway-service/internal/application/socketsession"
	"socket-gateway-service/internal/domain/devicesync"
	"socket-gateway-service/internal/domain/event"
	domainsocketio "socket-gateway-service/internal/domain/socketio"
	"socket-gateway-service/internal/domain/validate"
	socketiohandler "socket-gateway-service/internal/interfaces/socketio/handler"
	syncdevicehandler "socket-gateway-service/internal/interfaces/socketio/handler/syncdevice"
)

const (
	codeAdminNotAllowed = "ADMIN_NOT_ALLOWED"
	codeInvalidPayload  = "INVALID_PAYLOAD"
)

type Handler struct {
	deviceSync port.DeviceSyncClient
	dispatch   dispatcher.Dispatcher
	errors     domainsocketio.SocketErrorResponder
	sessions   socketsession.SocketSessionStore
}

func NewHandler(
	deviceSync port.DeviceSyncClient,
	dispatch dispatcher.Dispatcher,
	errors domainsocketio.SocketErrorResponder,
	sessions socketsession.SocketSessionStore,
) *Handler {
	return &Handler{
		deviceSync: deviceSync,
		dispatch:   dispatch,
		errors:     errors,
		sessions:   sessions,
	}
}

func (Handler) Event() string { return event.SyncDeviceBootstrapCompleted }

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

func (h *Handler) handle(ctx context.Context, socketID string, args []any) error {
	session, ok := h.sessions.Get(socketID)
	if !ok {
		return nil
	}

	payload, ok := decode(args)
	if !ok {
		h.emitError(ctx, socketID, codeInvalidPayload)
		return nil
	}
	if err := validate.UUIDv7("sessionId", strings.TrimSpace(payload.SessionID)); err != nil {
		fmt.Println("5555555555", err)
		slog.Warn("sync bootstrap:completed: invalid payload",
			"socket_id", socketID, "err", err)
		syncdevicehandler.EmitCancelledToSocket(ctx, h.dispatch, socketID, payload.SessionID)
		return nil
	}
	if socketsession.IsMobile(session.Role) {
		h.emitError(ctx, socketID, codeAdminNotAllowed)
		return nil
	}

	_, err := h.deviceSync.CompleteBootstrap(ctx, devicesync.CompleteBootstrapRequest{
		SessionID:      payload.SessionID,
		CallerUserID:   session.UserID,
		CallerDeviceID: session.DeviceID,
		IsMobile:       false,
	})
	if err != nil {
		if errors.Is(err, devicesync.ErrAdminNotAllowed) {
			h.emitError(ctx, socketID, codeAdminNotAllowed)
			return nil
		}
		if isClientRejection(err) {
			fmt.Println("666666666666", err)
			syncdevicehandler.EmitCancelledToSocket(ctx, h.dispatch, socketID, payload.SessionID)
			return nil
		}
		syncdevicehandler.EmitCancelledToSocket(ctx, h.dispatch, socketID, payload.SessionID)
		return fmt.Errorf("sync bootstrap:completed: %w", err)
	}
	return nil
}

func (h *Handler) emitError(ctx context.Context, socketID, code string) {
	frame := response.Error(event.SyncError, syncErrorData{Code: code})
	if err := h.dispatch.EmitLocal(ctx, socketID, frame); err != nil {
		slog.Warn("sync bootstrap:completed: error emit failed",
			"socket_id", socketID, "code", code, "err", err)
	}
}

func isClientRejection(err error) bool {
	var validationErr *devicesync.ValidationError
	if errors.As(err, &validationErr) {
		return true
	}
	for _, sentinel := range clientRejectionSentinels {
		if errors.Is(err, sentinel) {
			return true
		}
	}
	return false
}

var clientRejectionSentinels = []error{
	devicesync.ErrSessionNotFound,
	devicesync.ErrSessionMismatch,
	devicesync.ErrSessionNotInProgress,
}

func decode(args []any) (completedPayload, bool) {
	var p completedPayload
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
