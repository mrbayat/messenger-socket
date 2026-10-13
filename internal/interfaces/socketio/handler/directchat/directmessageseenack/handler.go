package directmessageseenack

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

// ReadReceiptsPrivacy is the slice of the account service this handler
// needs: whether both users of a direct chat have read receipts enabled.
type ReadReceiptsPrivacy interface {
	ReadReceiptsEnabledForBoth(ctx context.Context, senderID, receiverID string) (bool, error)
}

type Handler struct {
	validator directmessage.DirectMessageSeenAckValidator
	dispatch  dispatcher.Dispatcher
	acks      chatstateack.Recorder
	privacy   ReadReceiptsPrivacy
	errors    domainsocketio.SocketErrorResponder
	sessions  socketsession.SocketSessionStore
}

func NewHandler(
	validator directmessage.DirectMessageSeenAckValidator,
	dispatch dispatcher.Dispatcher,
	acks chatstateack.Recorder,
	privacy ReadReceiptsPrivacy,
	errors domainsocketio.SocketErrorResponder,
	sessions socketsession.SocketSessionStore,
) *Handler {
	return &Handler{
		validator: validator,
		dispatch:  dispatch,
		acks:      acks,
		privacy:   privacy,
		errors:    errors,
		sessions:  sessions,
	}
}

func (Handler) Event() string { return event.DirectMessageSeenAck }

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
	receiverDeviceID := session.DeviceID

	echo := directmessage.DirectMessageSeenAckEcho{
		ChatID:        payload.ChatID,
		LastSeenMsgID: payload.LastSeenMsgID,
	}
	if err := h.dispatch.EmitLocal(ctx, socketID, ackEnvelope{
		Event: event.DirectMessageSeenAck,
		Data:  echo,
	}); err != nil {
		slog.Warn("direct-message-seen-ack: echo emit failed",
			"socket_id", socketID,
			"last_seen_msg_id", payload.LastSeenMsgID,
			"err", err,
		)
	}

	readReceipts := h.readReceiptsEnabledForBoth(ctx, session.UserID, payload)

	ack := messagestate.CursorAck{
		UserID:   session.UserID,
		DeviceID: session.DeviceID,
		PeerID:   payload.SenderID,
		ChatID:   payload.ChatID,
		MsgID:    payload.LastSeenMsgID,
		SkipPeer: !readReceipts,
	}
	if !h.acks.Record(ctx, chatstateack.Seen, ack) {
		return nil
	}

	metrickit.MessageRead(ctx, "direct_message", "direct")

	if readReceipts {
		h.routeSeenToSender(ctx, payload)
	}

	// Companion notify: every live session of the acking user,
	// including the originator (that device ignores when deviceId
	// is its own). Offline companions pick it up from IDENTIFY's chatStates (mySeenMsgId).
	if err := h.dispatch.RouteToUser(ctx, session.UserID, response.Success(
		event.DirectMessageSeenSync,
		directmessage.DirectMessageSeenSyncEvent{
			ChatID:        payload.ChatID,
			LastSeenMsgID: payload.LastSeenMsgID,
			DeviceID:      receiverDeviceID,
		},
	)); err != nil {
		slog.Error("direct-message-seen-ack: seen-sync fanout failed (best-effort; ack flow continues)",
			"user_id", session.UserID,
			"last_seen_msg_id", payload.LastSeenMsgID,
			"err", err,
		)
	}

	return nil
}

// readReceiptsEnabledForBoth reports whether both the message sender and
// the reader have read receipts enabled. A privacy lookup failure fails
// closed.
func (h *Handler) readReceiptsEnabledForBoth(ctx context.Context, readerID string, payload directmessage.DirectChatSeenAckPayload) bool {
	enabled, err := h.privacy.ReadReceiptsEnabledForBoth(ctx, payload.SenderID, readerID)
	if err != nil {
		slog.Warn("direct-message-seen-ack: read-receipts privacy check failed; treating read receipts as disabled",
			"sender_id", payload.SenderID,
			"reader_id", readerID,
			"chat_id", payload.ChatID,
			"err", err,
		)
		return false
	}
	return enabled
}

// routeSeenToSender sends DIRECT_MESSAGE_SEEN to the message sender.
// Best-effort: a route failure is logged and the ack flow continues.
func (h *Handler) routeSeenToSender(ctx context.Context, payload directmessage.DirectChatSeenAckPayload) {
	if err := h.dispatch.RouteToUser(ctx, payload.SenderID, response.Success(
		event.DirectMessageSeen,
		directmessage.DirectMessageSeenEvent{
			ChatID:        payload.ChatID,
			LastSeenMsgID: payload.LastSeenMsgID,
		},
	)); err != nil {
		slog.Error("direct-message-seen-ack: seen fanout failed (best-effort; ack flow continues)",
			"sender_id", payload.SenderID,
			"last_seen_msg_id", payload.LastSeenMsgID,
			"err", err,
		)
	}
}

type ackEnvelope struct {
	Event string `json:"event"`
	Data  any    `json:"data"`
}

func decode(args []any) (directmessage.DirectChatSeenAckPayload, bool) {
	var p directmessage.DirectChatSeenAckPayload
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
