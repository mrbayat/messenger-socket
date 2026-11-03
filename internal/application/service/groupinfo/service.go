// Package groupinfo is the application-layer orchestration for group
// reads. Cache-first on group:info:{groupID} / group:members:{groupID}
// / user:groups:{userID}, gRPC fallback via GroupInternalClient
// (except IsUserInGroup — Redis-only).
//
// Onion: depends only on application ports (Cache, GroupInternalClient)
// and on domain types. No infrastructure imports.
package groupinfo

import (
	"context"
	"encoding/json"

	"socket-gateway-service/internal/application/cache/keys"
	"socket-gateway-service/internal/application/port"
	"socket-gateway-service/internal/domain/group"
)

// GroupInfoService is the reusable application-layer surface for
// group reads. Interface so later use cases depend on the
// abstraction (and tests can stub it).
type GroupInfoService interface {
	GetGroupInfo(ctx context.Context, groupID string) (group.Group, error)

	// GetGroupMemberIDs returns the active roster as user IDs only.
	// When excludeUserID is non-empty, that id is omitted from the
	// result (e.g. the typing sender). Empty excludeUserID means no
	// filter.
	GetGroupMemberIDs(ctx context.Context, groupID, excludeUserID string) ([]string, error)

	// ListUserActiveGroups returns active, non-deleted group ids for
	// one user. Cache-first on user:groups:{userID} (Redis SET);
	// miss falls through to GroupInternalClient.ListUserActiveGroups.
	// Empty slice (never nil on success) when the user has no groups.
	ListUserActiveGroups(ctx context.Context, userID string) ([]string, error)

	// IsUserInGroup reports whether groupID is in the user's active
	// groups SET (user:groups:{userID}). Redis-only — no gRPC
	// fallback. Missing key / absent member → (false, nil).
	IsUserInGroup(ctx context.Context, userID, groupID string) (bool, error)
}

// Service is the canonical implementation. Cache-first orchestration
// is inline, same shape as account.Service.
type Service struct {
	cache  port.Cache
	client port.GroupInternalClient
}

// NewService wires the service from its two dependencies.
func NewService(cache port.Cache, client port.GroupInternalClient) *Service {
	return &Service{cache: cache, client: client}
}

// GetGroupInfo runs the cache-first read for one group's info.
//
// Sequence:
//  1. Validate groupID (fail fast before any I/O).
//  2. Try Redis at group:info:{groupID}. Hit + valid JSON → return.
//  3. Miss / backend error / bad JSON → call GetGroupConfig and
//     return its result (or its error, unchanged).
//
// Cache writes are out of scope — group-service owns the write path.
func (s *Service) GetGroupInfo(ctx context.Context, groupID string) (group.Group, error) {
	if groupID == "" {
		return group.Group{}, ErrEmptyGroupID
	}
	if v, hit := fetchJSON[group.Group](ctx, s.cache, keys.GroupInfo(groupID)); hit {
		return v, nil
	}
	return s.client.GetGroupConfig(ctx, groupID)
}

// GetGroupMemberIDs runs the cache-first read for one group's member
// user IDs.
//
// Sequence:
//  1. Validate groupID (fail fast before any I/O).
//  2. Try Redis HASH at group:members:{groupID}. Field names are the
//     user IDs; values ({role, joinedAt, customTitle}) are ignored.
//     Key present (even if empty) → return those IDs.
//  3. Miss / backend error → call GetGroupMembers and return its
//     user IDs (or its error, unchanged).
//  4. If excludeUserID is set, drop that id from the result.
//
// Cache writes are out of scope — group-service owns the write path.
func (s *Service) GetGroupMemberIDs(ctx context.Context, groupID, excludeUserID string) ([]string, error) {
	if groupID == "" {
		return nil, ErrEmptyGroupID
	}
	var ids []string
	if cached, hit := fetchMemberIDs(ctx, s.cache, keys.GroupMembers(groupID)); hit {
		ids = cached
	} else {
		list, err := s.client.GetGroupMembers(ctx, groupID)
		if err != nil {
			return nil, err
		}
		ids = memberIDs(list)
	}
	return withoutUserID(ids, excludeUserID), nil
}

// ListUserActiveGroups runs the cache-first read for one user's
// active group ids.
//
// Sequence:
//  1. Validate userID (fail fast before any I/O).
//  2. Try Redis SET at user:groups:{userID}. Key present → return
//     SMEMBERS with the empty-list sentinel "_" filtered out (a SET
//     of only "_" means cached empty membership — do NOT gRPC).
//  3. Miss / backend error → call ListUserActiveGroups and return
//     its ids (or its error, unchanged).
//
// Cache writes are out of scope — group-service owns the SADD path
// (including writing "_" when the user has no groups).
func (s *Service) ListUserActiveGroups(ctx context.Context, userID string) ([]string, error) {
	if userID == "" {
		return nil, ErrEmptyUserID
	}
	if cached, hit := fetchActiveGroupIDs(ctx, s.cache, keys.UserActiveGroups(userID)); hit {
		return cached, nil
	}
	ids, err := s.client.ListUserActiveGroups(ctx, userID)
	if err != nil {
		return nil, err
	}
	if ids == nil {
		return []string{}, nil
	}
	return ids, nil
}

// IsUserInGroup checks membership via a single SISMEMBER on
// user:groups:{userID} for groupID. No gRPC, no other Redis keys.
//
// Sequence:
//  1. Validate userID and groupID (fail fast before any I/O).
//  2. SISMEMBER user:groups:{userID} groupID.
//  3. Return the boolean (missing key → false) or the cache error.
func (s *Service) IsUserInGroup(ctx context.Context, userID, groupID string) (bool, error) {
	if userID == "" {
		return false, ErrEmptyUserID
	}
	if groupID == "" {
		return false, ErrEmptyGroupID
	}
	return s.cache.SIsMember(ctx, keys.UserActiveGroups(userID), groupID)
}

// withoutUserID drops excludeUserID from ids. Empty exclude → ids unchanged.
func withoutUserID(ids []string, excludeUserID string) []string {
	if excludeUserID == "" || len(ids) == 0 {
		return ids
	}
	out := make([]string, 0, len(ids))
	for _, id := range ids {
		if id == excludeUserID {
			continue
		}
		out = append(out, id)
	}
	return out
}

// fetchJSON is the same graceful-degradation contract as account:
// cache errors and bad JSON fall through to the caller (gRPC).
func fetchJSON[T any](ctx context.Context, c port.Cache, key string) (T, bool) {
	var zero T
	raw, found, err := c.Get(ctx, key)
	if err != nil || !found {
		return zero, false
	}
	var v T
	if err := json.Unmarshal(raw, &v); err != nil {
		return zero, false
	}
	return v, true
}

// fetchMemberIDs reads HASH field names at key. EXISTS distinguishes a
// present (possibly empty) roster from a miss. Cache errors degrade
// to a miss so the caller can fall through to gRPC.
func fetchMemberIDs(ctx context.Context, c port.Cache, key string) ([]string, bool) {
	exists, err := c.Exists(ctx, key)
	if err != nil || !exists {
		return nil, false
	}
	pairs, err := c.HGetAll(ctx, key)
	if err != nil {
		return nil, false
	}
	ids := make([]string, 0, len(pairs))
	for id := range pairs {
		if id == "" {
			continue
		}
		ids = append(ids, id)
	}
	return ids, true
}

// fetchActiveGroupIDs reads SET members at key. EXISTS distinguishes a
// present set from a miss — SMembers alone cannot, because a missing
// key also returns []. The empty-membership sentinel "_" is stripped
// so callers see [] and never gRPC on a cached-empty hit. Cache errors
// degrade to a miss so the caller can fall through to gRPC.
func fetchActiveGroupIDs(ctx context.Context, c port.Cache, key string) ([]string, bool) {
	exists, err := c.Exists(ctx, key)
	if err != nil || !exists {
		return nil, false
	}
	members, err := c.SMembers(ctx, key)
	if err != nil {
		return nil, false
	}
	out := make([]string, 0, len(members))
	for _, id := range members {
		if id == "" || id == keys.UserActiveGroupsEmptySentinel {
			continue
		}
		out = append(out, id)
	}
	return out, true
}

func memberIDs(list group.MemberList) []string {
	out := make([]string, 0, len(list.Members))
	for _, m := range list.Members {
		if m.UserID == "" {
			continue
		}
		out = append(out, m.UserID)
	}
	return out
}

var _ GroupInfoService = (*Service)(nil)
