package syncdevicebootstrapcompleted

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"

	"github.com/matfagroup/otelkit/wskit"
	"github.com/zishang520/socket.io/v2/socket"

	"socket-gateway-service/internal/application/response"
	"socket-gateway-service/internal/application/routing/dispatcher"
	devicebootstrapsvc "socket-gateway-service/internal/application/service/devicebootstrap"
	syncdevicebootstrapcompletedvalidatorsvc "socket-gateway-service/internal/application/service/syncdevicebootstrapcompletedvalidator"
	"socket-gateway-service/internal/application/socketsession"
	"socket-gateway-service/internal/domain/event"
	domainsocketio "socket-gateway-service/internal/domain/socketio"
	socketiohandler "socket-gateway-service/internal/interfaces/socketio/handler"
	syncdevicehandler "socket-gateway-service/internal/interfaces/socketio/handler/syncdevice"
)

const (
	codeAdminNotAllowed = "ADMIN_NOT_ALLOWED"
	codeInvalidPayload  = "INVALID_PAYLOAD"
)

type completedPayload struct {
	SessionID string `json:"sessionId"`
}

type syncErrorData struct {
	Code string `json:"code"`
}

type Handler struct {
	bootstrap devicebootstrapsvc.BootstrapService
	dispatch  dispatcher.Dispatcher
	errors    domainsocketio.SocketErrorResponder
	sessions  socketsession.SocketSessionStore
	validator *syncdevicebootstrapcompletedvalidatorsvc.Service
}

func NewHandler(
	bootstrap devicebootstrapsvc.BootstrapService,
	dispatch dispatcher.Dispatcher,
	errors domainsocketio.SocketErrorResponder,
	sessions socketsession.SocketSessionStore,
) *Handler {
	return &Handler{
		bootstrap: bootstrap,
		dispatch:  dispatch,
		errors:    errors,
		sessions:  sessions,
		validator: syncdevicebootstrapcompletedvalidatorsvc.NewService(),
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
	if err := h.validator.Validate(syncdevicebootstrapcompletedvalidatorsvc.Payload{
		SessionID: payload.SessionID,
	}); err != nil {
		slog.Warn("sync bootstrap:completed: invalid payload",
			"socket_id", socketID, "err", err)
		syncdevicehandler.EmitCancelledToSocket(ctx, h.dispatch, socketID, payload.SessionID)
		return nil
	}
	fmt.Println("syncdevicebootstrapcompleted")
	if socketsession.IsMobile(session.Role) {
		h.emitError(ctx, socketID, codeAdminNotAllowed)
		return nil
	}

	_, valid, err := h.bootstrap.CompleteBootstrap(ctx, payload.SessionID, session.UserID, session.DeviceID)
	if err != nil {
		syncdevicehandler.EmitCancelledToSocket(ctx, h.dispatch, socketID, payload.SessionID)
		return fmt.Errorf("sync bootstrap:completed: %w", err)
	}
	if !valid {
		syncdevicehandler.EmitCancelledToSocket(ctx, h.dispatch, socketID, payload.SessionID)
		return nil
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
