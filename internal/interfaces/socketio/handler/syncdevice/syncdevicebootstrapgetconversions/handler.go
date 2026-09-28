package syncdevicebootstrapgetconversions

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
	syncdevicebootstrapgetconversionsvalidatorsvc "socket-gateway-service/internal/application/service/syncdevicebootstrapgetconversionsvalidator"
	"socket-gateway-service/internal/application/socketsession"
	"socket-gateway-service/internal/domain/event"
	domainsocketio "socket-gateway-service/internal/domain/socketio"
	socketiohandler "socket-gateway-service/internal/interfaces/socketio/handler"
)

const (
	codeAdminNotAllowed = "ADMIN_NOT_ALLOWED"
	codeInvalidPayload  = "INVALID_PAYLOAD"
)

type getConversionsPayload struct {
	SessionID  string `json:"sessionId"`
	BatchIndex *int   `json:"batchIndex"`
}

type conversionsData struct {
	SessionID     string          `json:"sessionId"`
	BatchIndex    int             `json:"batchIndex"`
	Conversations json.RawMessage `json:"conversations"`
}

type syncErrorData struct {
	Code string `json:"code"`
}

type Handler struct {
	bootstrap devicebootstrapsvc.BootstrapService
	dispatch  dispatcher.Dispatcher
	errors    domainsocketio.SocketErrorResponder
	sessions  socketsession.SocketSessionStore
	validator *syncdevicebootstrapgetconversionsvalidatorsvc.Service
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
		validator: syncdevicebootstrapgetconversionsvalidatorsvc.NewService(),
	}
}

func (Handler) Event() string { return event.SyncDeviceBootstrapGetConversions }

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
	if err := h.validator.Validate(syncdevicebootstrapgetconversionsvalidatorsvc.Payload{
		SessionID:  payload.SessionID,
		BatchIndex: payload.BatchIndex,
	}); err != nil {
		slog.Warn("sync bootstrap:get:conversions: invalid payload",
			"socket_id", socketID, "err", err)
		h.emitError(ctx, socketID, codeInvalidPayload)
		return nil
	}

	isAdmin := socketsession.IsMobile(session.Role)
	if isAdmin {
		h.emitError(ctx, socketID, codeAdminNotAllowed)
		return nil
	}

	sess, valid, err := h.bootstrap.SessionInfo(ctx, session.DeviceID, session.UserID, session.DeviceID, isAdmin)
	if err != nil {
		return fmt.Errorf("sync bootstrap:get:conversions: %w", err)
	}
	if !valid || sess.SessionID != payload.SessionID || sess.Status != devicebootstrapsvc.StatusInProgress {
		h.emitError(ctx, socketID, codeInvalidPayload)
		return nil
	}

	fmt.Println("syncdevicebootstrapgetconversions")
	blob, found, err := h.bootstrap.GetBatch(ctx, payload.SessionID, *payload.BatchIndex)
	if err != nil {
		return fmt.Errorf("sync bootstrap:get:conversions: %w", err)
	}
	if !found {
		h.emitError(ctx, socketID, codeInvalidPayload)
		return nil
	}
	if len(blob) == 0 {
		blob = []byte("[]")
	}

	frame := response.Success(event.SyncDeviceBootstrapGetConversionsAck, conversionsData{
		SessionID:     payload.SessionID,
		BatchIndex:    *payload.BatchIndex,
		Conversations: json.RawMessage(blob),
	})
	if err := h.dispatch.EmitLocal(ctx, socketID, frame); err != nil {
		slog.Warn("sync bootstrap:get:conversions: emit failed (best-effort)",
			"socket_id", socketID, "session_id", payload.SessionID, "batch_index", *payload.BatchIndex, "err", err)
	}
	return nil
}

func (h *Handler) emitError(ctx context.Context, socketID, code string) {
	frame := response.Error(event.SyncError, syncErrorData{Code: code})
	if err := h.dispatch.EmitLocal(ctx, socketID, frame); err != nil {
		slog.Warn("sync bootstrap:get:conversions: error emit failed",
			"socket_id", socketID, "code", code, "err", err)
	}
}

func decode(args []any) (getConversionsPayload, bool) {
	var p getConversionsPayload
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
