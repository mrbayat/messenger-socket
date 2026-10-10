package directmessagedeliveredack

import (
	"context"
	"encoding/json"
	"log/slog"

	"github.com/matfagroup/otelkit/logkit"
	"github.com/matfagroup/otelkit/metrickit"
	"github.com/matfagroup/otelkit/wskit"
	"github.com/zishang520/socket.io/v2/socket"

	"socket-gateway-service/internal/application/response"
	"socket-gateway-service/internal/application/routing/dispatcher"
	"socket-gateway-service/internal/application/service/chatstateack"
	"socket-gateway-service/internal/application/socketsession"
	"socket-gateway-service/internal/domain/chat/directmessage"
	"socket-gateway-service/internal/domain/event"
	"socket-gateway-service/internal/domain/messagestate"
	domainsocketio "socket-gateway-service/internal/domain/socketio"
	socketiohandler "socket-gateway-service/internal/interfaces/socketio/handler"
)

type Handler struct {
	validator directmessage.DirectMessageDeliveredAckValidator
	dispatch  dispatcher.Dispatcher
	acks      chatstateack.Recorder
	errors    domainsocketio.SocketErrorResponder
	sessions  socketsession.SocketSessionStore
}

func NewHandler(
	validator directmessage.DirectMessageDeliveredAckValidator,
	dispatch dispatcher.Dispatcher,
	acks chatstateack.Recorder,
	errors domainsocketio.SocketErrorResponder,
	sessions socketsession.SocketSessionStore,
) *Handler {
	return &Handler{
		validator: validator,
		dispatch:  dispatch,
		acks:      acks,
		errors:    errors,
		sessions:  sessions,
	}
}

func (Handler) Event() string { return event.DirectMessageDeliveredAck }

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
	payload, decodeOK := decode(args)
	if !decodeOK {
		_ = h.errors.EmitBadRequest(ctx, socketID)
		return nil
	}

	if err := h.validator.Validate(payload); err != nil {
		slog.WarnContext(ctx, "bad request: validation failed",
			slog.String("event", h.Event()),
			slog.String("socket_id", socketID),
			slog.Any("error", err),
			logkit.Component("socketio"),
		)
		_ = h.errors.EmitBadRequest(ctx, socketID)
		return nil
	}

	session, ok := h.sessions.Get(socketID)
	if !ok {
		return nil
	}

	echo := directmessage.DirectMessageDeliveredAckEcho{
		ChatID:             payload.ChatID,
		LastDeliveredMsgID: payload.LastDeliveredMsgID,
	}
	if err := h.dispatch.EmitLocal(ctx, socketID, response.Success(event.DirectMessageDeliveredAck, echo)); err != nil {
		slog.Warn("direct-message-delivered-ack: echo emit failed",
			"socket_id", socketID,
			"last_delivered_msg_id", payload.LastDeliveredMsgID,
			"err", err,
		)
	}

	ack := messagestate.CursorAck{
		UserID:   session.UserID,
		DeviceID: session.DeviceID,
		PeerID:   payload.SenderID,
		ChatID:   payload.ChatID,
		MsgID:    payload.LastDeliveredMsgID,
	}
	if !h.acks.Record(ctx, chatstateack.Delivered, ack) {
		return nil
	}

	metrickit.MessageDelivered(ctx, "direct_message", "direct")

	if err := h.dispatch.RouteToUser(ctx, payload.SenderID, response.Success(
		event.DirectMessageDeliveredConfirm,
		directmessage.DirectMessageDeliveredConfirmEvent{
			ChatID:             payload.ChatID,
			LastDeliveredMsgID: payload.LastDeliveredMsgID,
		},
	)); err != nil {
		slog.Error("direct-message-delivered-ack: confirm fanout failed (best-effort; ack flow continues)",
			"sender_id", payload.SenderID,
			"last_delivered_msg_id", payload.LastDeliveredMsgID,
			"err", err,
		)
	}

	return nil
}

func decode(args []any) (directmessage.DirectChatDeliveredAckPayload, bool) {
	var p directmessage.DirectChatDeliveredAckPayload
	if len(args) == 0 {
		return p, false
	}
	switch v := args[0].(type) {
	case string:
		if err := json.Unmarshal([]byte(v), &p); err != nil {
			return p, false
		}
	case []byte:
		if err := json.Unmarshal(v, &p); err != nil {
			return p, false
		}
	default:
		raw, err := json.Marshal(v)
		if err != nil {
			return p, false
		}
		if err := json.Unmarshal(raw, &p); err != nil {
			return p, false
		}
	}
	return p, true
}
