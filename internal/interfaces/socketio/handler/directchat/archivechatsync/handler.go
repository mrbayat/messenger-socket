// Package archivechatsync handles ARCHIVE_CHAT_SYNC: decode
// {chatId, archived} → SetChatArchived → RouteToUser plaintext
// {chatId, archived, deviceId} to every live session of that user
// (including origin — no separate ACK). Same value again is success.
// Route failures are best-effort (logged); offline clients recover
// from IDENTIFY chatStates.archived.
//
// handle() returns nil for handled outcomes; SetChatArchived failure
// becomes INTERNAL_SERVER_ERROR via WithErrorRecovery.
package archivechatsync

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
	"socket-gateway-service/internal/domain/chat/archivechat"
	"socket-gateway-service/internal/domain/event"
	domainsocketio "socket-gateway-service/internal/domain/socketio"
	socketiohandler "socket-gateway-service/internal/interfaces/socketio/handler"
)

// Handler implements handler.Registrar for ARCHIVE_CHAT_SYNC.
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
func (Handler) Event() string { return event.ArchiveChatSync }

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

	if err := h.chatStates.SetChatArchived(ctx, session.UserID, payload.ChatID, payload.Archived); err != nil {
		return fmt.Errorf("archive-chat-sync: set archived: %w", err)
	}

	notify := response.Success(event.ArchiveChatSync, archivechat.ArchiveChatSyncEvent{
		ChatID:   payload.ChatID,
		Archived: payload.Archived,
		DeviceID: session.DeviceID,
	})
	if routeErr := h.dispatch.RouteToUser(ctx, session.UserID, notify); routeErr != nil {
		slog.Error("archive-chat-sync: fanout failed (best-effort; archive is durable)",
			"chat_id", payload.ChatID,
			"user_id", session.UserID,
			"err", routeErr)
	}

	return nil
}

func decode(args []any) (archivechat.ArchiveChatSyncPayload, bool) {
	var p archivechat.ArchiveChatSyncPayload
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
