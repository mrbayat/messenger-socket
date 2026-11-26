// Package groupchatleave orchestrates the group:chat:leave Socket.IO
// event — the group counterpart of CHAT_LEAVE and the symmetric close
// of group:chat:join. Validates groupId and schedules UnsubscribeGroup
// on the bounded async pool. No leave ack and no members-online emit.
package groupchatleave

import (
	"context"
	"log/slog"

	"github.com/matfagroup/otelkit/logkit"

	"socket-gateway-service/internal/application/port"
	presencesubscribersvc "socket-gateway-service/internal/application/service/presencesubscriber"
	"socket-gateway-service/internal/application/socketsession"
	"socket-gateway-service/internal/domain/event"
	"socket-gateway-service/internal/domain/groupmessaging"
	domainsocketio "socket-gateway-service/internal/domain/socketio"
)

// UseCase is the interface the handler depends on.
type UseCase interface {
	Handle(ctx context.Context, socketID string, req groupmessaging.GroupChatLeavePayload) error
}

// Service is the canonical implementation.
type Service struct {
	presence presencesubscribersvc.PresenceSubscriber
	async    port.AsyncRunner
	errors   domainsocketio.SocketErrorResponder
	sessions socketsession.SocketSessionStore
}

// NewService wires the use case from its ports.
func NewService(
	presence presencesubscribersvc.PresenceSubscriber,
	async port.AsyncRunner,
	errors domainsocketio.SocketErrorResponder,
	sessions socketsession.SocketSessionStore,
) *Service {
	return &Service{
		presence: presence,
		async:    async,
		errors:   errors,
		sessions: sessions,
	}
}

// Handle validates the payload and schedules UnsubscribeGroup (no leave
// ack, no members-online).
func (s *Service) Handle(ctx context.Context, socketID string, req groupmessaging.GroupChatLeavePayload) error {
	session, ok := s.sessions.Get(socketID)
	if !ok {
		return nil
	}
	if session.UserID == "" || session.DeviceID == "" {
		slog.Warn("group-leave: malformed session (missing userId or deviceId)",
			"socket_id", socketID)
		return s.errors.EmitInternalError(ctx, socketID)
	}

	if err := req.Validate(); err != nil {
		slog.WarnContext(ctx, "bad request: validation failed",
			slog.String("event", event.GroupLeave),
			slog.String("socket_id", socketID),
			slog.Any("error", err),
			logkit.Component("groupchatleave"),
		)
		return s.errors.EmitBadRequest(ctx, socketID)
	}

	groupID := req.GroupID
	userID := session.UserID
	s.async.Run(func(asyncCtx context.Context) {
		s.unsubscribeGroup(asyncCtx, groupID, userID)
	})

	return nil
}

func (s *Service) unsubscribeGroup(ctx context.Context, groupID, userID string) {
	if err := s.presence.UnsubscribeGroup(ctx, groupID, userID); err != nil {
		slog.Warn("group-leave: presence unsubscribe failed (best-effort)",
			"group_id", groupID,
			"user_id", userID,
			"err", err)
	}
}
