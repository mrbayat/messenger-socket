// Package deletegroupmessage binds the group:delete:message Socket.IO
// event: session identity → GMS DeleteGroupMessage (batch of 1..30) →
// group:delete:message:ack when every target deleted, then best-effort
// group:receive:message per ok item via RouteToUsers. Item-error /
// ACCESS_DENIED skip fan-out.
package deletegroupmessage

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
	deletegroupmessageuc "socket-gateway-service/internal/application/usecase/deletegroupmessage"
	"socket-gateway-service/internal/domain/event"
	"socket-gateway-service/internal/domain/groupmessaging"
	domainsocketio "socket-gateway-service/internal/domain/socketio"
	socketiohandler "socket-gateway-service/internal/interfaces/socketio/handler"
)

// Handler implements socketiohandler.Registrar for group:delete:message.
type Handler struct {
	sessions socketsession.SocketSessionStore
	uc       deletegroupmessageuc.UseCase
	dispatch dispatcher.Dispatcher
	errors   domainsocketio.SocketErrorResponder
}

// NewHandler wires the handler from its four dependencies.
func NewHandler(
	sessions socketsession.SocketSessionStore,
	uc deletegroupmessageuc.UseCase,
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
func (Handler) Event() string { return event.DeleteGroupMessage }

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
		slog.Warn("group-delete: malformed session (missing userId or deviceId)",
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
	result, err := h.uc.Execute(ctx, deletegroupmessageuc.Command{
		UserID:           session.UserID,
		DeviceID:         session.DeviceID,
		GroupID:          groupID,
		TargetMessageIDs: payload.TargetMessageIDs,
	})
	if err != nil {
		if errors.Is(err, port.ErrGRPCInvalidArgument) {
			_ = h.errors.EmitBadRequest(ctx, socketID)
			return nil
		}
		return err
	}

	if result.AccessDenied {
		slog.Warn("group-delete: access denied (not message owner)",
			"user_id", session.UserID)
		_ = h.errors.EmitAccessDenied(ctx, socketID)
		return nil
	}
	if len(result.FailedIDs) > 0 {
		ack := response.Success(event.GroupMessageNotFound, groupmessaging.GroupMessageRef{
			GroupID:          groupID,
			TargetMessageIDs: result.FailedIDs,
		})
		if emitErr := h.dispatch.EmitLocal(ctx, socketID, ack); emitErr != nil {
			slog.Warn("group-delete: group:message:notfound emit failed",
				"socket_id", socketID,
				"err", emitErr)
		}
		return nil
	}

	ack := response.Success(event.DeleteGroupMessageAck,
		groupmessaging.ToDeleteAckData(groupID, result.DeletedIDs, result.UserIDs))
	if emitErr := h.dispatch.EmitLocal(ctx, socketID, ack); emitErr != nil {
		slog.Warn("group-delete: ack emit failed",
			"socket_id", socketID,
			"err", emitErr)
	}

	if targets := groupmessaging.FanoutTargets(result.UserIDs); len(targets) > 0 {
		for _, item := range result.Items {
			if item.Error != "" || item.MessageID == "" {
				continue
			}
			receive := response.Success(event.GroupReceiveMessage,
				groupmessaging.ToReceiveDelete(
					groupID,
					session.UserID,
					session.DeviceID,
					item,
				))
			if routeErr := h.dispatch.RouteToUsers(ctx, targets, receive); routeErr != nil {
				slog.Error("group-delete: receive fanout failed (best-effort; delete is durable)",
					"group_id", groupID,
					"user_id", session.UserID,
					"target_message_id", item.TargetMessageID,
					"err", routeErr)
			}
		}
	}
	return nil
}

// decode mirrors sendgroupmessage: string / []byte / default marshal.
func decode(args []any) (groupmessaging.DeletePayload, bool) {
	var p groupmessaging.DeletePayload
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
