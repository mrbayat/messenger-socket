// Package groupinfo is the application-layer orchestration for group
// reads. Cache-first on group:info:{groupID} / group:members:{groupID},
// gRPC fallback via GroupInternalClient.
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
