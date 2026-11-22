// Package groupchatleave orchestrates the group:chat:leave Socket.IO
// event — the group counterpart of CHAT_LEAVE and the symmetric close
// of group:chat:join. Validates groupId, then in parallel loads the
// roster (GetGroupMemberIDs) and the viewer's last-seen privacy
// (LastSeenVisibilityClosed). On membership miss → warn log and stop
// (no client emit). After membership succeeds, schedules MarkGroupRead
// (GMS tip watermark) on the bounded async pool. When last-seen is
// open, also schedules UnsubscribeGroup. Closed last-seen skips
// presence work. No leave ack and no members-online emit.
package groupchatleave

import (
	"context"
	"errors"
	"log/slog"

	"github.com/matfagroup/otelkit/logkit"
	"golang.org/x/sync/errgroup"

	"socket-gateway-service/internal/application/port"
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
	gms      port.GroupMessagingClient
	accounts accountsvc.UserAccountService
	presence presencesubscribersvc.PresenceSubscriber
	async    port.AsyncRunner
	errors   domainsocketio.SocketErrorResponder
	sessions socketsession.SocketSessionStore
}

// NewService wires the use case from its ports.
func NewService(
	groups groupinfo.GroupInfoService,
	gms port.GroupMessagingClient,
	accounts accountsvc.UserAccountService,
	presence presencesubscribersvc.PresenceSubscriber,
	async port.AsyncRunner,
	errors domainsocketio.SocketErrorResponder,
	sessions socketsession.SocketSessionStore,
) *Service {
	return &Service{
		groups:   groups,
		gms:      gms,
		accounts: accounts,
		presence: presence,
		async:    async,
		errors:   errors,
		sessions: sessions,
	}
}

// Handle validates the payload, loads roster + last-seen privacy in
// parallel, silently stops on miss/non-member (log only), schedules
// async MarkGroupRead, and when last-seen is open also schedules
// UnsubscribeGroup (no leave ack, no members-online).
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
		slog.Warn("group-leave: roster miss or non-member (silent)",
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

	s.async.Run(func(asyncCtx context.Context) {
		s.unsubscribeGroup(asyncCtx, groupID, userID)
	})

	return nil
}

func (s *Service) markGroupRead(ctx context.Context, groupID, userID, deviceID string) {
	if _, err := s.gms.MarkGroupRead(ctx, groupmessaging.MarkReadRequest{
		GroupID:  groupID,
		UserID:   userID,
		DeviceID: deviceID,
	}); err != nil {
		slog.Warn("group-leave: MarkGroupRead failed (best-effort)",
			"group_id", groupID,
			"user_id", userID,
			"err", err)
	}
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
