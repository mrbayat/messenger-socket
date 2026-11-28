// Package listuseractivegroups is the Socket.IO event handler for
// group:active:list — returns the authenticated user's active,
// non-deleted group IDs via GroupInfoService.ListUserActiveGroups
// (cache-first on Redis user:groups:{userId}, gRPC fallback).
package listuseractivegroups

import (
	"context"
	"log/slog"

	"github.com/matfagroup/otelkit/wskit"
	"github.com/zishang520/socket.io/v2/socket"

	"socket-gateway-service/internal/application/response"
	"socket-gateway-service/internal/application/routing/dispatcher"
	"socket-gateway-service/internal/application/service/groupinfo"
	"socket-gateway-service/internal/application/socketsession"
	"socket-gateway-service/internal/domain/event"
	"socket-gateway-service/internal/domain/groupmessaging"
	domainsocketio "socket-gateway-service/internal/domain/socketio"
	socketiohandler "socket-gateway-service/internal/interfaces/socketio/handler"
)

// Handler implements socketiohandler.Registrar for group:active:list.
type Handler struct {
	sessions socketsession.SocketSessionStore
	groups   groupinfo.GroupInfoService
	dispatch dispatcher.Dispatcher
	errors   domainsocketio.SocketErrorResponder
}

// NewHandler wires the handler.
func NewHandler(
	sessions socketsession.SocketSessionStore,
	groups groupinfo.GroupInfoService,
	dispatch dispatcher.Dispatcher,
	errors domainsocketio.SocketErrorResponder,
) *Handler {
	return &Handler{
		sessions: sessions,
		groups:   groups,
		dispatch: dispatch,
		errors:   errors,
	}
}

// Event returns the inbound Socket.IO event name.
func (Handler) Event() string { return event.ListUserActiveGroups }

// Bind installs the listener on s. WithErrorRecovery translates a
// panic or non-nil return into INTERNAL_SERVER_ERROR.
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

func (h *Handler) handle(ctx context.Context, socketID string, _ []any) error {
	session, ok := h.sessions.Get(socketID)
	if !ok {
		return nil
	}
	if session.UserID == "" || session.DeviceID == "" {
		slog.Warn("list-user-active-groups: malformed session (missing userId or deviceId)",
			"socket_id", socketID)
		_ = h.errors.EmitInternalError(ctx, socketID)
		return nil
	}

	groupIDs, err := h.groups.ListUserActiveGroups(ctx, session.UserID)
	if err != nil {
		return err
	}

	ack := response.Success(event.ListUserActiveGroupsAck, groupmessaging.ToActiveGroupsAckData(groupIDs))
	if emitErr := h.dispatch.EmitLocal(ctx, socketID, ack); emitErr != nil {
		slog.Warn("list-user-active-groups: ack emit failed",
			"socket_id", socketID,
			"user_id", session.UserID,
			"err", emitErr)
	}
	return nil
}
