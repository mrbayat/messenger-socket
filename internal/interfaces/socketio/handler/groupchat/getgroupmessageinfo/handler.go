// Package getgroupmessageinfo binds the group:message:info Socket.IO
// event: session user → GMS GetGroupMessageReceipts (sender-only
// receipt list for one body message) → group:message:info:ack via
// EmitLocal to the originating socket.
package getgroupmessageinfo

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"

	"github.com/matfagroup/otelkit/logkit"
	"github.com/matfagroup/otelkit/wskit"
	"github.com/zishang520/socket.io/v2/socket"

	"socket-gateway-service/internal/application/port"
	"socket-gateway-service/internal/application/response"
	"socket-gateway-service/internal/application/routing/dispatcher"
	"socket-gateway-service/internal/application/socketsession"
	getgroupmessageinfouc "socket-gateway-service/internal/application/usecase/getgroupmessageinfo"
	"socket-gateway-service/internal/domain/event"
	"socket-gateway-service/internal/domain/groupmessaging"
	domainsocketio "socket-gateway-service/internal/domain/socketio"
	socketiohandler "socket-gateway-service/internal/interfaces/socketio/handler"
)

// Handler implements socketiohandler.Registrar for group:message:info.
type Handler struct {
	sessions socketsession.SocketSessionStore
	uc       getgroupmessageinfouc.UseCase
	dispatch dispatcher.Dispatcher
	errors   domainsocketio.SocketErrorResponder
}

// NewHandler wires the handler from its four dependencies.
func NewHandler(
	sessions socketsession.SocketSessionStore,
	uc getgroupmessageinfouc.UseCase,
	dispatch dispatcher.Dispatcher,
	errors domainsocketio.SocketErrorResponder,
) *Handler {
	return &Handler{
		sessions: sessions,
		uc:       uc,
		dispatch: dispatch,
		errors:   errors,
	}
}

// Event returns the inbound Socket.IO event name.
func (Handler) Event() string { return event.GroupMessageInfo }

// Bind installs the listener on s. WithErrorRecovery translates a
// panic / non-nil return into INTERNAL_SERVER_ERROR.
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
	if session.UserID == "" || session.DeviceID == "" {
		slog.Warn("group-message-info: malformed session (missing userId or deviceId)",
			"socket_id", socketID)
		_ = h.errors.EmitInternalError(ctx, socketID)
		return nil
	}

	payload, decodeOK := decode(args)
	if !decodeOK {
		slog.WarnContext(ctx, "bad request: invalid payload",
			slog.String("event", h.Event()),
			slog.String("socket_id", socketID),
			logkit.Component("socketio"),
		)
		_ = h.errors.EmitBadRequest(ctx, socketID)
		return nil
	}
	if err := payload.Validate(); err != nil {
		slog.WarnContext(ctx, "bad request: validation failed",
			slog.String("event", h.Event()),
			slog.String("socket_id", socketID),
			slog.Any("error", err),
			logkit.Component("socketio"),
		)
		_ = h.errors.EmitBadRequest(ctx, socketID)
		return nil
	}

	groupID := payload.GroupID
	result, err := h.uc.Execute(ctx, getgroupmessageinfouc.Command{
		UserID:    session.UserID,
		DeviceID:  session.DeviceID,
		GroupID:   groupID,
		MessageID: payload.MessageID,
	})
	if err != nil {
		if errors.Is(err, port.ErrGRPCInvalidArgument) {
			_ = h.errors.EmitBadRequest(ctx, socketID)
			return nil
		}
		return err
	}

	switch {
	case result.AccessDenied:
		slog.Warn("group-message-info: access denied (not message sender)",
			"user_id", session.UserID,
			"group_id", groupID)
		_ = h.errors.EmitAccessDenied(ctx, socketID)
		return nil
	case result.MessageMiss:
		h.emit(ctx, socketID, event.GroupMessageNotFound, groupmessaging.GroupMessageRef{
			GroupID:          groupID,
			TargetMessageIDs: []string{payload.MessageID},
		})
		return nil
	case result.NotFound:
		h.emit(ctx, socketID, event.GroupNotFound, groupmessaging.GroupRef{GroupID: groupID})
		return nil
	}

	h.emit(ctx, socketID, event.GroupMessageInfoAck,
		groupmessaging.ToReceiptsAckData(groupID, result.MessageID, result.Receipts))
	return nil
}

func (h *Handler) emit(ctx context.Context, socketID, eventName string, data any) {
	ack := response.Success(eventName, data)
	if emitErr := h.dispatch.EmitLocal(ctx, socketID, ack); emitErr != nil {
		slog.Warn("group-message-info: emit failed",
			"socket_id", socketID,
			"event", eventName,
			"err", emitErr)
	}
}

func decode(args []any) (groupmessaging.ReceiptsPayload, bool) {
	var p groupmessaging.ReceiptsPayload
	if len(args) == 0 || args[0] == nil {
		return p, false
	}
	switch v := args[0].(type) {
	case string:
		if v == "" {
			return p, false
		}
		if err := json.Unmarshal([]byte(v), &p); err != nil {
			return p, false
		}
		return p, true
	case []byte:
		if len(v) == 0 {
			return p, false
		}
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
