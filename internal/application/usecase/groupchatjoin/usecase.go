// Package groupchatjoin orchestrates the group:chat:join Socket.IO event —
// the group counterpart of CHAT_JOIN. Validates groupId, then in parallel
// loads the roster (GetGroupMemberIDs) and the viewer's last-seen privacy
// (LastSeenVisibilityClosed). On a miss — unknown group OR the caller is
// not in the roster — emits group:notfound {groupId} to the originating
// socket and stops; the two cases are deliberately indistinguishable
// (enumeration-safe). When last-seen is open, schedules SubscribeGroup +
// group:members:online on the bounded async pool. Closed last-seen skips
// presence work. No group:chat:join:ack yet.
package groupchatjoin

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
	getgroupmembersonlineuc "socket-gateway-service/internal/application/usecase/getgroupmembersonline"
	"socket-gateway-service/internal/domain/event"
	"socket-gateway-service/internal/domain/groupmessaging"
	domainsocketio "socket-gateway-service/internal/domain/socketio"
)

// UseCase is the interface the handler depends on.
type UseCase interface {
	Handle(ctx context.Context, socketID string, req groupmessaging.GroupChatJoinPayload) error
}

// Service is the canonical implementation.
type Service struct {
	groups        groupinfo.GroupInfoService
	accounts      accountsvc.UserAccountService
	membersOnline getgroupmembersonlineuc.UseCase
	presence      presencesubscribersvc.PresenceSubscriber
	dispatch      dispatcher.Dispatcher
	async         port.AsyncRunner
	errors        domainsocketio.SocketErrorResponder
	sessions      socketsession.SocketSessionStore
}

// NewService wires the use case from its ports.
func NewService(
	groups groupinfo.GroupInfoService,
	accounts accountsvc.UserAccountService,
	membersOnline getgroupmembersonlineuc.UseCase,
	presence presencesubscribersvc.PresenceSubscriber,
	dispatch dispatcher.Dispatcher,
	async port.AsyncRunner,
	errors domainsocketio.SocketErrorResponder,
	sessions socketsession.SocketSessionStore,
) *Service {
	return &Service{
		groups:        groups,
		accounts:      accounts,
		membersOnline: membersOnline,
		presence:      presence,
		dispatch:      dispatch,
		async:         async,
		errors:        errors,
		sessions:      sessions,
	}
}

// Handle validates the payload, loads roster + last-seen privacy in
// parallel, answers group:notfound on miss/non-member, and when
// last-seen is open schedules SubscribeGroup + members-online (no join
// ack).
func (s *Service) Handle(ctx context.Context, socketID string, req groupmessaging.GroupChatJoinPayload) error {
	session, ok := s.sessions.Get(socketID)
	if !ok {
		return nil
	}
	if session.UserID == "" || session.DeviceID == "" {
		slog.Warn("group-join: malformed session (missing userId or deviceId)",
			"socket_id", socketID)
		return s.errors.EmitInternalError(ctx, socketID)
	}

	if err := req.Validate(); err != nil {
		slog.WarnContext(ctx, "bad request: validation failed",
			slog.String("event", event.GroupJoin),
			slog.String("socket_id", socketID),
			slog.Any("error", err),
			logkit.Component("groupchatjoin"),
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
		slog.Warn("group-join: parallel roster/privacy fetch failed",
			"socket_id", socketID,
			"group_id", req.GroupID,
			"user_id", session.UserID,
			"err", err)
		return s.errors.EmitInternalError(ctx, socketID)
	}
	if rosterErr != nil || !containsID(roster, session.UserID) {
		slog.Warn("group-join: roster miss or non-member",
			"socket_id", socketID,
			"group_id", req.GroupID,
			"user_id", session.UserID,
			"err", rosterErr)
		s.emitGroupNotFound(ctx, socketID, req.GroupID)
		return nil
	}

	if lastSeenClosed {
		return nil
	}

	groupID := req.GroupID
	userID := session.UserID
	targets := excludeUserID(roster, userID)
	s.async.Run(func(asyncCtx context.Context) {
		s.subscribeGroup(asyncCtx, groupID, userID)
		s.emitMembersOnline(asyncCtx, socketID, userID, groupID, targets)
	})

	return nil
}

// emitGroupNotFound answers the originating socket with group:notfound
// {groupId} (status success — the shared enumeration-safe miss of the
// group events). Unknown group and non-member produce the same frame.
// Best-effort: an emit failure is logged, never surfaced.
func (s *Service) emitGroupNotFound(ctx context.Context, socketID, groupID string) {
	msg := response.Success(event.GroupNotFound, groupmessaging.GroupRef{GroupID: groupID})
	if err := s.dispatch.EmitLocal(ctx, socketID, msg); err != nil {
		slog.Warn("group-join: group:notfound emit failed (best-effort)",
			"socket_id", socketID,
			"group_id", groupID,
			"err", err)
	}
}

func (s *Service) subscribeGroup(ctx context.Context, groupID, userID string) {
	if err := s.presence.SubscribeGroup(ctx, groupID, userID); err != nil {
		slog.Warn("group-join: presence subscribe failed (best-effort)",
			"group_id", groupID,
			"user_id", userID,
			"err", err)
	}
}

// emitMembersOnline runs getgroupmembersonline.Execute on the already
// filtered targets and pushes group:members:online when OnlineCount > 0.
// Zero is a silent no-op (no empty snapshot). Best-effort: errors are
// logged and skipped.
func (s *Service) emitMembersOnline(ctx context.Context, socketID, userID, groupID string, targets []string) {
	result, err := s.membersOnline.Execute(ctx, userID, targets)
	if err != nil {
		slog.Warn("group-join: members-online failed (best-effort)",
			"socket_id", socketID,
			"group_id", groupID,
			"user_id", userID,
			"err", err)
		return
	}
	if result.OnlineCount <= 0 {
		return
	}

	msg := response.Success(event.GroupMembersOnline, groupmessaging.MembersOnlineData{
		GroupID:     groupID,
		OnlineCount: result.OnlineCount,
	})
	if err := s.dispatch.EmitLocal(ctx, socketID, msg); err != nil {
		slog.Warn("group-join: members-online emit failed (best-effort)",
			"socket_id", socketID,
			"group_id", groupID,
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

func excludeUserID(ids []string, userID string) []string {
	if userID == "" || len(ids) == 0 {
		return ids
	}
	out := make([]string, 0, len(ids))
	for _, id := range ids {
		if id == userID {
			continue
		}
		out = append(out, id)
	}
	return out
}

func isGroupMiss(err error) bool {
	return errors.Is(err, port.ErrGRPCNotFound) ||
		errors.Is(err, port.ErrGRPCFailedPrecondition) ||
		errors.Is(err, groupinfo.ErrEmptyGroupID)
}
