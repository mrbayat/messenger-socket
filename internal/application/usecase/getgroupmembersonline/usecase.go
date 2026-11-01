// Package getgroupmembersonline orchestrates group:members:online —
// how many other group members are privacy-visible ONLINE for the
// session user.
//
// Flow:
//  1. GetGroupMemberIDs(groupID, "") — full roster; enforce membership
//  2. Drop requester from that roster (excludeUserID semantics, local)
//  3. ResolveMany(viewer=userID, targets) — privacy-aware presence
//  4. Count Status == ONLINE
//
// Unknown group / non-member → NotFound (enumeration-safe). Empty
// others roster → onlineCount 0 (success). Not web-gated.
package getgroupmembersonline

import (
	"context"
	"errors"

	"socket-gateway-service/internal/application/port"
	"socket-gateway-service/internal/application/service/groupinfo"
	"socket-gateway-service/internal/application/service/presenceresolver"
	"socket-gateway-service/internal/domain/presence"
)

// UseCase is the interface the handler depends on.
type UseCase interface {
	Execute(ctx context.Context, userID, groupID string) (Result, error)
}

// Result is the use-case outcome. NotFound means emit group:notfound.
// OnlineCount is set only on success (others online; requester excluded).
type Result struct {
	OnlineCount int
	NotFound    bool
}

// Service is the canonical implementation.
type Service struct {
	groups   groupinfo.GroupInfoService
	presence presenceresolver.PresenceResolver
}

// NewService wires the use case from GroupInfo + PresenceResolver.
func NewService(
	groups groupinfo.GroupInfoService,
	presenceSvc presenceresolver.PresenceResolver,
) *Service {
	return &Service{groups: groups, presence: presenceSvc}
}

// Execute returns how many other members look ONLINE to userID.
// Caller must pass non-empty UUIDv7s (handler validates first).
func (s *Service) Execute(ctx context.Context, userID, groupID string) (Result, error) {
	roster, err := s.groups.GetGroupMemberIDs(ctx, groupID, "")
	if err != nil {
		if isGroupMiss(err) {
			return Result{NotFound: true}, nil
		}
		return Result{}, err
	}
	if !containsID(roster, userID) {
		return Result{NotFound: true}, nil
	}

	targets := excludeUserID(roster, userID)
	resolved, err := s.presence.ResolveMany(ctx, userID, targets)
	if err != nil {
		return Result{}, err
	}

	count := 0
	for _, r := range resolved {
		if r.Status != nil && *r.Status == presence.PresenceStatusOnline {
			count++
		}
	}
	return Result{OnlineCount: count}, nil
}

func containsID(ids []string, want string) bool {
	for _, id := range ids {
		if id == want {
			return true
		}
	}
	return false
}

// excludeUserID drops userID from ids (same semantics as
// GetGroupMemberIDs's excludeUserID, applied to an already-fetched roster).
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
