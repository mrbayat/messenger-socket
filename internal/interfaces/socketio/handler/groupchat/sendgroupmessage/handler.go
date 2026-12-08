// Package sendgroupmessage binds the group:send:message Socket.IO event:
// session identity → GMS SendGroupMessage → group:send:message:ack on
// the originating socket, then best-effort group:receive:message via
// RouteToUsers to the GMS roster. Still no DeviceEventStore /
// group-service membership check. Miss / mismatch skip fan-out.
package sendgroupmessage

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"strconv"

	"github.com/matfagroup/otelkit/logkit"
	"github.com/matfagroup/otelkit/wskit"
	"github.com/zishang520/socket.io/v2/socket"

	"socket-gateway-service/internal/application/port"
	"socket-gateway-service/internal/application/response"
	"socket-gateway-service/internal/application/routing/dispatcher"
	"socket-gateway-service/internal/application/socketsession"
	sendgroupmessageuc "socket-gateway-service/internal/application/usecase/sendgroupmessage"
	"socket-gateway-service/internal/domain/event"
	"socket-gateway-service/internal/domain/groupmessaging"
	domainsocketio "socket-gateway-service/internal/domain/socketio"
	socketiohandler "socket-gateway-service/internal/interfaces/socketio/handler"
)

// Handler implements socketiohandler.Registrar for group:send:message.
type Handler struct {
	sessions     socketsession.SocketSessionStore
	uc           sendgroupmessageuc.UseCase
	dispatch     dispatcher.Dispatcher
	notification groupmessaging.MessageNotificationProcessor
	errors       domainsocketio.SocketErrorResponder
}

// NewHandler wires the handler from its dependencies.
func NewHandler(
	sessions socketsession.SocketSessionStore,
	uc sendgroupmessageuc.UseCase,
	dispatch dispatcher.Dispatcher,
	notification groupmessaging.MessageNotificationProcessor,
	errors domainsocketio.SocketErrorResponder,
) *Handler {
	return &Handler{
		sessions:     sessions,
		uc:           uc,
		dispatch:     dispatch,
		notification: notification,
		errors:       errors,
	}
}

// Event returns the inbound Socket.IO event name.
func (Handler) Event() string { return event.SendGroupMessage }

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
		slog.Warn("group-send: malformed session (missing userId or deviceId)",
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
	clientMessageID := payload.ClientMessageID
	result, err := h.uc.Execute(ctx, sendgroupmessageuc.Command{
		UserID:                    session.UserID,
		DeviceID:                  session.DeviceID,
		GroupID:                   groupID,
		ClientMessageID:           clientMessageID,
		Epoch:                     payload.Epoch,
		ParticipantMobileRevision: payload.ParticipantMobileRevision,
		ParticipantWebRevision:    payload.ParticipantWebRevision,
		Ciphertext:                payload.CiphertextBytes(),
		MessageType:               payload.MessageType,
		Distributions:             payload.Envelopes(),
	})
	if err != nil {
		if errors.Is(err, port.ErrGRPCInvalidArgument) {
			_ = h.errors.EmitBadRequest(ctx, socketID)
			return nil
		}
		return err
	}

	if result.Mismatch != nil {
		ack := response.Success(event.GroupFenceMismatch,
			groupmessaging.ToSendFenceMismatchData(groupID, clientMessageID, *result.Mismatch))
		if emitErr := h.dispatch.EmitLocal(ctx, socketID, ack); emitErr != nil {
			slog.Warn("group-send: group:fence:mismatch emit failed",
				"socket_id", socketID,
				"err", emitErr)
		}
		return nil
	}
	if result.AccessDenied {
		slog.Warn("group-send: access denied",
			"user_id", session.UserID,
			"group_id", groupID)
		_ = h.errors.EmitAccessDenied(ctx, socketID)
		return nil
	}
	if result.NotFound {
		ack := response.Success(event.GroupNotFound, groupmessaging.GroupRef{GroupID: groupID})
		if emitErr := h.dispatch.EmitLocal(ctx, socketID, ack); emitErr != nil {
			slog.Warn("group-send: group:notfound emit failed",
				"socket_id", socketID,
				"err", emitErr)
		}
		return nil
	}

	ack := response.Success(event.SendGroupMessageAck,
		groupmessaging.ToSendAckData(groupID, clientMessageID, result.Ack))
	if emitErr := h.dispatch.EmitLocal(ctx, socketID, ack); emitErr != nil {
		slog.Warn("group-send: ack emit failed",
			"socket_id", socketID,
			"err", emitErr)
	}

	if targets := groupmessaging.FanoutTargets(result.Ack.UserIDs); len(targets) > 0 {
		receive := response.Success(event.GroupReceiveMessage,
			groupmessaging.ToReceiveData(
				groupID,
				session.UserID,
				session.DeviceID,
				payload.CiphertextBytes(),
				payload.MessageType,
				result.Ack,
			))
		if routeErr := h.dispatch.RouteToUsers(ctx, targets, receive); routeErr != nil {
			slog.Error("group-send: receive fanout failed (best-effort; message is durable)",
				"group_id", groupID,
				"user_id", session.UserID,
				"err", routeErr)
		}
		// Push only for body messages (messageType=1). Status rows
		// still fan out live but never trigger chat:group:new.
		if payload.MessageType == groupmessaging.MessageTypeBody {
			h.notification.Process(
				ctx,
				groupID,
				session.UserID,
				session.DeviceID,
				result.Ack.MessageID,
				strconv.FormatInt(int64(payload.MessageType), 10),
				targets,
			)
		}
	}
	return nil
}

// decode mirrors getgroupfence: string / []byte / default marshal.
func decode(args []any) (groupmessaging.SendPayload, bool) {
	var p groupmessaging.SendPayload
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
