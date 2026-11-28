// Package editgroupmessage binds the group:edit:message Socket.IO event:
// session identity → GMS EditGroupMessage → group:edit:message:ack on
// the originating socket, then best-effort group:receive:message via
// RouteToUsers to the GMS roster. Miss / mismatch / denied /
// message-miss skip fan-out.
package editgroupmessage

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
	editgroupmessageuc "socket-gateway-service/internal/application/usecase/editgroupmessage"
	"socket-gateway-service/internal/domain/event"
	"socket-gateway-service/internal/domain/groupmessaging"
	domainsocketio "socket-gateway-service/internal/domain/socketio"
	socketiohandler "socket-gateway-service/internal/interfaces/socketio/handler"
)

// Handler implements socketiohandler.Registrar for group:edit:message.
type Handler struct {
	sessions socketsession.SocketSessionStore
	uc       editgroupmessageuc.UseCase
	dispatch dispatcher.Dispatcher
	errors   domainsocketio.SocketErrorResponder
}

// NewHandler wires the handler from its four dependencies.
func NewHandler(
	sessions socketsession.SocketSessionStore,
	uc editgroupmessageuc.UseCase,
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
func (Handler) Event() string { return event.EditGroupMessage }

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
		slog.Warn("group-edit: malformed session (missing userId or deviceId)",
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
	result, err := h.uc.Execute(ctx, editgroupmessageuc.Command{
		UserID:                    session.UserID,
		DeviceID:                  session.DeviceID,
		GroupID:                   groupID,
		TargetMessageID:           payload.TargetMessageID,
		ClientMessageID:           clientMessageID,
		Epoch:                     payload.Epoch,
		ParticipantMobileRevision: payload.ParticipantMobileRevision,
		ParticipantWebRevision:    payload.ParticipantWebRevision,
		Ciphertext:                payload.CiphertextBytes(),
		Distributions:             payload.Envelopes(),
	})
	if err != nil {
		if errors.Is(err, port.ErrGRPCInvalidArgument) {
			_ = h.errors.EmitBadRequest(ctx, socketID)
			return nil
		}
		return err
	}

	switch {
	case result.Mismatch != nil:
		h.emit(ctx, socketID, event.GroupFenceMismatch,
			groupmessaging.ToSendFenceMismatchData(groupID, clientMessageID, *result.Mismatch))
	case result.AccessDenied:
		slog.Warn("group-edit: access denied (not message owner)",
			"user_id", session.UserID)
		_ = h.errors.EmitAccessDenied(ctx, socketID)
	case result.MessageMiss:
		h.emit(ctx, socketID, event.GroupMessageNotFound, groupmessaging.GroupMessageRef{
			GroupID:          groupID,
			TargetMessageIDs: []string{payload.TargetMessageID},
		})
	case result.NotFound:
		h.emit(ctx, socketID, event.GroupNotFound, groupmessaging.GroupRef{GroupID: groupID})
	default:
		h.emit(ctx, socketID, event.EditGroupMessageAck,
			groupmessaging.ToEditAckData(groupID, clientMessageID, result.Ack))
		if targets := groupmessaging.FanoutTargets(result.Ack.UserIDs); len(targets) > 0 {
			receive := response.Success(event.GroupReceiveMessage,
				groupmessaging.ToReceiveEdit(
					groupID,
					session.UserID,
					session.DeviceID,
					payload.CiphertextBytes(),
					result.Ack,
				))
			if routeErr := h.dispatch.RouteToUsers(ctx, targets, receive); routeErr != nil {
				slog.Error("group-edit: receive fanout failed (best-effort; edit is durable)",
					"group_id", groupID,
					"user_id", session.UserID,
					"err", routeErr)
			}
		}
	}
	return nil
}

// emit sends a success envelope to the originating socket only; a failed
// emit (socket gone) is logged, not returned.
func (h *Handler) emit(ctx context.Context, socketID, eventName string, data any) {
	if err := h.dispatch.EmitLocal(ctx, socketID, response.Success(eventName, data)); err != nil {
		slog.Warn("group-edit: emit failed",
			"socket_id", socketID,
			"event", eventName,
			"err", err)
	}
}

// decode mirrors sendgroupmessage: string / []byte / default marshal.
func decode(args []any) (groupmessaging.EditPayload, bool) {
	var p groupmessaging.EditPayload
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
