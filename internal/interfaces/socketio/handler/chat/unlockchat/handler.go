// Package unlockchat handles chat:unlock: validate chatId → UnlockChat gRPC →
// RouteToUser ack {chatId, deviceId} to every live session of the unlocking user
// (including the originator). Already-unlocked is success. Route failures are
// best-effort (logged); offline clients recover from IDENTIFY chatStates.locked.
//
// handle() returns nil for handled outcomes; UnlockChat failure becomes
// INTERNAL_SERVER_ERROR via WithErrorRecovery.
package unlockchat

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
	"socket-gateway-service/internal/domain/chat/unlockchat"
	"socket-gateway-service/internal/domain/event"
	domainsocketio "socket-gateway-service/internal/domain/socketio"
	socketiohandler "socket-gateway-service/internal/interfaces/socketio/handler"
)

// Handler implements handler.Registrar for chat:unlock.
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
func (Handler) Event() string { return event.UnlockChat }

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
	if session.UserID == "" || session.DeviceID == "" {
		slog.Warn("unlock-chat: malformed session (missing userId or deviceId)",
			"socket_id", socketID)
		_ = h.errors.EmitInternalError(ctx, socketID)
		return nil
	}

	if err := h.chatStates.UnlockChat(ctx, session.UserID, payload.ChatID); err != nil {
		return fmt.Errorf("unlock-chat: unlock: %w", err)
	}

	ack := response.Success(event.UnlockChatAck, unlockchat.UnlockChatAckPayload{
		ChatID:   payload.ChatID,
		DeviceID: session.DeviceID,
	})
	if routeErr := h.dispatch.RouteToUser(ctx, session.UserID, ack); routeErr != nil {
		slog.Error("unlock-chat: ack fanout failed (best-effort; unlock is durable)",
			"chat_id", payload.ChatID,
			"user_id", session.UserID,
			"err", routeErr)
	}
	return nil
}

func decode(args []any) (unlockchat.UnlockChatPayload, bool) {
	var p unlockchat.UnlockChatPayload
	if len(args) == 0 {
		return p, false
	}
	var raw []byte
	switch v := args[0].(type) {
	case string:
		raw = []byte(v)
	case []byte:
		raw = v
	default:
		var err error
		raw, err = json.Marshal(v)
		if err != nil {
			return p, false
		}
	}
	if err := json.Unmarshal(raw, &p); err != nil {
		return p, false
	}
	return p, true
}
