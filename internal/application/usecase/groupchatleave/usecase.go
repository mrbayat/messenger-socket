// Package groupchatleave orchestrates the group:chat:leave Socket.IO
// event — the group counterpart of CHAT_LEAVE and the symmetric close
// of group:chat:join. Validates groupId, then in parallel loads the
// roster (GetGroupMemberIDs) and the viewer's last-seen privacy
// (LastSeenVisibilityClosed). On membership miss → group:notfound.
// When last-seen is open, schedules UnsubscribeGroup on the bounded
// async pool. Closed last-seen skips that work. No leave ack and no
// members-online emit.
package groupchatleave

import (
	"context"
	"errors"
	"log/slog"

	"github.com/matfagroup/otelkit/logkit"
	"golang.org/x/sync/errgroup"

	"socket-gateway-service/internal/application/port"
	"socket-gateway-service/internal/application/response"
	"socket-gateway-service/internal/application/routing/dispatcher"
	accountsvc "socket-gateway-service/internal/application/service/account"
	"socket-gateway-service/internal/application/service/groupinfo"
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
	groups   groupinfo.GroupInfoService
	accounts accountsvc.UserAccountService
	presence presencesubscribersvc.PresenceSubscriber
	dispatch dispatcher.Dispatcher
	async    port.AsyncRunner
	errors   domainsocketio.SocketErrorResponder
	sessions socketsession.SocketSessionStore
}

// NewService wires the use case from its ports.
func NewService(
	groups groupinfo.GroupInfoService,
	accounts accountsvc.UserAccountService,
	presence presencesubscribersvc.PresenceSubscriber,
	dispatch dispatcher.Dispatcher,
	async port.AsyncRunner,
	errors domainsocketio.SocketErrorResponder,
	sessions socketsession.SocketSessionStore,
) *Service {
	return &Service{
		groups:   groups,
		accounts: accounts,
		presence: presence,
		dispatch: dispatch,
		async:    async,
		errors:   errors,
		sessions: sessions,
	}
}

// Handle validates the payload, loads roster + last-seen privacy in
// parallel, emits group:notfound on miss/non-member, and when last-seen
// is open schedules UnsubscribeGroup (no leave ack, no members-online).
func (s *Service) Handle(ctx context.Context, socketID string, req groupmessaging.GroupChatLeavePayload) error {
	session, ok := s.sessions.Get(socketID)
	if !ok {
		return nil
	}
	if session.UserID == "" {
		slog.Warn("group-leave: malformed session (missing userId)",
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

	var (
		roster         []string
		rosterErr      error
		lastSeenClosed bool
	)
	g, gctx := errgroup.WithContext(ctx)
	g.Go(func() error {
		roster, rosterErr = s.groups.GetGroupMemberIDs(gctx, req.GroupID, "")
		// Soft miss: return nil so errgroup does not cancel privacy.
		if isGroupMiss(rosterErr) {
			return nil
		}
		return rosterErr
	})
	g.Go(func() error {
		var err error
		lastSeenClosed, err = s.accounts.LastSeenVisibilityClosed(gctx, session.UserID)
		return err
	})
	if err := g.Wait(); err != nil {
		slog.Warn("group-leave: parallel roster/privacy fetch failed",
			"socket_id", socketID,
			"group_id", req.GroupID,
			"user_id", session.UserID,
			"err", err)
		return s.errors.EmitInternalError(ctx, socketID)
	}
	if rosterErr != nil || !containsID(roster, session.UserID) {
		return s.emitNotFound(ctx, socketID, req.GroupID)
	}
	if lastSeenClosed {
		return nil
	}

	groupID := req.GroupID
	userID := session.UserID
	s.async.Run(func(asyncCtx context.Context) {
		s.unsubscribeGroup(asyncCtx, groupID, userID)
	})

	return nil
}

func (s *Service) emitNotFound(ctx context.Context, socketID, groupID string) error {
	miss := response.Success(event.GroupNotFound, groupmessaging.GroupRef{GroupID: groupID})
	if err := s.dispatch.EmitLocal(ctx, socketID, miss); err != nil {
		slog.Warn("group-leave: group:notfound emit failed",
			"socket_id", socketID,
			"err", err)
		return err
	}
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

func containsID(ids []string, want string) bool {
	for _, id := range ids {
		if id == want {
			return true
		}
	}
	return false
}

func isGroupMiss(err error) bool {
	return errors.Is(err, port.ErrGRPCNotFound) ||
		errors.Is(err, port.ErrGRPCFailedPrecondition) ||
		errors.Is(err, groupinfo.ErrEmptyGroupID)
}
