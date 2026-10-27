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
	"socket-gateway-service/internal/application/socketsession"
	"socket-gateway-service/internal/domain/event"
	domainsocketio "socket-gateway-service/internal/domain/socketio"
	socketiohandler "socket-gateway-service/internal/interfaces/socketio/handler"
)

const (
	codeAdminNotAllowed = "ADMIN_NOT_ALLOWED"
	codeInvalidPayload  = "INVALID_PAYLOAD"
)

type Handler struct {
	bootstrap devicebootstrapsvc.BootstrapService
	dispatch  dispatcher.Dispatcher
	errors    domainsocketio.SocketErrorResponder
	sessions  socketsession.SocketSessionStore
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
	if err := payload.validate(); err != nil {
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

	blob, found, err := h.bootstrap.GetBatch(ctx, payload.SessionID, *payload.BatchIndex)
	if err != nil {
		return fmt.Errorf("sync bootstrap:get:conversions: %w", err)
	}
	if !found {
		h.emitError(ctx, socketID, codeInvalidPayload)
		return nil
	}
	conversations, clientState := splitBatchBlob(blob)

	frame := response.Success(event.SyncDeviceBootstrapGetConversionsAck, conversionsData{
		SessionID:     payload.SessionID,
		BatchIndex:    *payload.BatchIndex,
		Conversations: conversations,
		ClientState:   clientState,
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

// splitBatchBlob unpacks a Redis batch value into conversations (+
// optional clientState). Legacy blobs are a bare conversations array;
// newer blobs with clientState are {conversations, clientState}.
func splitBatchBlob(blob []byte) (conversations, clientState json.RawMessage) {
	if len(blob) == 0 {
		return json.RawMessage("[]"), nil
	}
	trim := blob
	for len(trim) > 0 && (trim[0] == ' ' || trim[0] == '\t' || trim[0] == '\n' || trim[0] == '\r') {
		trim = trim[1:]
	}
	if len(trim) == 0 {
		return json.RawMessage("[]"), nil
	}
	if trim[0] == '[' {
		return json.RawMessage(blob), nil
	}
	var wrap struct {
		Conversations json.RawMessage `json:"conversations"`
		ClientState   json.RawMessage `json:"clientState"`
	}
	if err := json.Unmarshal(blob, &wrap); err != nil || len(wrap.Conversations) == 0 {
		return json.RawMessage("[]"), nil
	}
	if len(wrap.ClientState) == 0 || string(wrap.ClientState) == "null" {
		return wrap.Conversations, nil
	}
	return wrap.Conversations, wrap.ClientState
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
