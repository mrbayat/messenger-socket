// Package groupchatjoin orchestrates the group:chat:join Socket.IO event —
// the group counterpart of CHAT_JOIN. Validates groupId, then in parallel
// loads the roster (GetGroupMemberIDs) and the viewer's last-seen privacy
// (LastSeenVisibilityClosed). On membership miss → warn log and stop
// (no client emit). After membership succeeds, schedules MarkGroupRead
// (GMS tip watermark)
// on the bounded async pool. When last-seen is open, also schedules
// SubscribeGroup + group:members:online. Closed last-seen skips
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
	gms           port.GroupMessagingClient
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
	gms port.GroupMessagingClient,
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
		gms:           gms,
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
// parallel, silently stops on miss/non-member (log only), schedules
// async MarkGroupRead, and when last-seen is open also schedules
// SubscribeGroup + members-online (no join ack).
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
		slog.Warn("group-join: roster miss or non-member (silent)",
			"socket_id", socketID,
			"group_id", req.GroupID,
			"user_id", session.UserID,
			"err", rosterErr)
		return nil
	}

	groupID := req.GroupID
	userID := session.UserID
	deviceID := session.DeviceID
	s.async.Run(func(asyncCtx context.Context) {
		s.markGroupRead(asyncCtx, groupID, userID, deviceID)
	})
	if lastSeenClosed {
		return nil
	}

	targets := excludeUserID(roster, userID)
	s.async.Run(func(asyncCtx context.Context) {
		s.subscribeGroup(asyncCtx, groupID, userID)
		s.emitMembersOnline(asyncCtx, socketID, userID, groupID, targets)
	})

	return nil
}

func (s *Service) markGroupRead(ctx context.Context, groupID, userID, deviceID string) {
	if _, err := s.gms.MarkGroupRead(ctx, groupmessaging.MarkReadRequest{
		GroupID:  groupID,
		UserID:   userID,
		DeviceID: deviceID,
	}); err != nil {
		slog.Warn("group-join: MarkGroupRead failed (best-effort)",
			"group_id", groupID,
			"user_id", userID,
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
