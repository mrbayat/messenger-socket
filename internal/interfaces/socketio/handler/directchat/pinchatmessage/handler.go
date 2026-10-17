// Package pinchatmessage contains the Socket.IO event handler for
// directchat:pin:message. The handler pins one message in a direct chat:
//
//  1. Decodes {chatId, messageId, receiverUserId} → BAD_REQUEST on
//     failure.
//
//  2. Validates → BAD_REQUEST on failure (detail is observability-only).
//
//  3. Captures the authenticated session (UserID + DeviceID). The
//     registry-wide auth middleware guarantees the session is present;
//     the defensive !ok branch covers the disconnect-cleanup race.
//
//  4. PinChatMessage(chatId, messageId, session.UserID, receiverUserId)
//     on message-state-service. Failure → INTERNAL_SERVER_ERROR: no
//     ack, no fanout. Pinning an already-pinned message is success.
//
//  5. ACKs the originating socket with directchat:pin:message:ack
//     {chatId, messageId}.
//
//  6. Fans out directchat:pin:message {chatId, messageId, deviceId} to
//     both the pinner and the receiver via RouteToUsers. Best-effort: a
//     route failure is logged; offline clients recover from IDENTIFY
//     chatStates.pinnedMsgIds.
//
// Handler-recovery contract: handle() returns nil for every HANDLED
// outcome (success, validation rejection). Non-nil — a chat-state pin
// or ack failure — is translated by WithErrorRecovery into
// INTERNAL_SERVER_ERROR without exposing the cause to the client.
package pinchatmessage

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"

	"github.com/matfagroup/otelkit/logkit"
	"github.com/matfagroup/otelkit/wskit"
	"github.com/zishang520/socket.io/v2/socket"

	"socket-gateway-service/internal/application/port"
	"socket-gateway-service/internal/application/response"
	"socket-gateway-service/internal/application/routing/dispatcher"
	"socket-gateway-service/internal/application/socketsession"
	"socket-gateway-service/internal/domain/chat/directmessage"
	"socket-gateway-service/internal/domain/event"
	domainsocketio "socket-gateway-service/internal/domain/socketio"
	socketiohandler "socket-gateway-service/internal/interfaces/socketio/handler"
)

// Handler implements handler.Registrar for directchat:pin:message.
type Handler struct {
	chatStates port.ChatStateClient
	dispatch   dispatcher.Dispatcher
	errors     domainsocketio.SocketErrorResponder
	sessions   socketsession.SocketSessionStore
}

// NewHandler wires the handler from its dependencies.
func NewHandler(
	chatStates port.ChatStateClient,
	dispatch dispatcher.Dispatcher,
	errors domainsocketio.SocketErrorResponder,
	sessions socketsession.SocketSessionStore,
) *Handler {
	return &Handler{
		chatStates: chatStates,
		dispatch:   dispatch,
		errors:     errors,
		sessions:   sessions,
	}
}

// Event returns the event-name constant this handler binds to.
func (Handler) Event() string { return event.PinChatMessage }

// Bind installs the listener on s, wrapped by WithErrorRecovery.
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

	session, ok := h.sessions.Get(socketID)
	if !ok {
		return nil
	}

	if err := h.chatStates.PinChatMessage(
		ctx,
		payload.ChatID,
		payload.MessageID,
		session.UserID,
		payload.ReceiverUserID,
	); err != nil {
		return fmt.Errorf("pin-chat-message: pin: %w", err)
	}

	if err := h.dispatch.EmitLocal(ctx, socketID, response.Success(
		event.PinChatMessageAck,
		directmessage.PinChatMessageAckPayload{
			ChatID:    payload.ChatID,
			MessageID: payload.MessageID,
		},
	)); err != nil {
		return fmt.Errorf("pin-chat-message: emit ack: %w", err)
	}

	notify := response.Success(
		event.PinChatMessage,
		directmessage.PinChatMessageEvent{
			ChatID:    payload.ChatID,
			MessageID: payload.MessageID,
			DeviceID:  session.DeviceID,
		},
	)
	if err := h.dispatch.RouteToUsers(ctx, []string{session.UserID, payload.ReceiverUserID}, notify); err != nil {
		slog.Error("pin-chat-message: fanout failed (best-effort; pin is durable)",
			"chat_id", payload.ChatID,
			"message_id", payload.MessageID,
			"err", err,
		)
	}

	return nil
}

func decode(args []any) (directmessage.PinChatMessagePayload, bool) {
	var p directmessage.PinChatMessagePayload
	if len(args) == 0 {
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
