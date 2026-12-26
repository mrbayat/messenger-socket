// Package groupinfo is the application-layer orchestration for group
// reads. Cache-first on group:members:summaries:{groupID},
// user:groups:{userID} (JSON), and user:groups:version:{userID}
// (plain string), gRPC fallback via GroupInternalClient.
//
// Onion: depends only on application ports (Cache, GroupInternalClient).
// No infrastructure imports.
package groupinfo

import (
	"context"
	"encoding/json"
	"time"

	"socket-gateway-service/internal/application/cache/keys"
	"socket-gateway-service/internal/application/port"
	"socket-gateway-service/internal/domain/group"
)

const memberStatusActive int16 = 1

type cachedMemberSummary struct {
	UserID string `json:"user_id"`
	Role   int16  `json:"role"`
	Status int16  `json:"status"`
}

// cachedUserGroup matches group-messaging-service Redis payload for
// user:groups:{userID} ({group_id, created_by, joined_at, is_active}).
// joined_at is a JSON timestamp. A zero joined_at means the row was
// written before that field existed.
type cachedUserGroup struct {
	GroupID   string    `json:"group_id"`
	CreatedBy string    `json:"created_by"`
	JoinedAt  time.Time `json:"joined_at"`
	IsActive  bool      `json:"is_active"`
}

// GroupInfoService is the reusable application-layer surface for
// group reads. Interface so later use cases depend on the
// abstraction (and tests can stub it).
type GroupInfoService interface {
	// GetGroupMemberIDs returns the active roster as user IDs only.
	// When excludeUserID is non-empty, that id is omitted from the
	// result (e.g. the typing sender). Empty excludeUserID means no
	// filter.
	GetGroupMemberIDs(ctx context.Context, groupID, excludeUserID string) ([]string, error)

	// ListUserGroups returns all user_groups rows for one user (active
	// and inactive). Cache-first on user:groups:{userID}; miss falls
	// through to GroupInternalClient.ListUserGroups. Empty slice
	// (never nil on success) when the user has no groups.
	ListUserGroups(ctx context.Context, userID string) ([]group.UserGroup, error)

	// ListUserActiveGroups returns only active group IDs for one user
	// (IsActive true). Same cache/gRPC path as ListUserGroups, then
	// filtered. Empty slice (never nil on success) when none are active.
	ListUserActiveGroups(ctx context.Context, userID string) ([]string, error)

	// GetUserGroupsVersion returns the user's groups version string
	// (canonical TimeUUID, or "-" when Cassandra has no row).
	// Cache-first on user:groups:version:{userID}; miss falls through
	// to GroupInternalClient.GetUserGroupsVersion.
	GetUserGroupsVersion(ctx context.Context, userID string) (string, error)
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

// GetGroupMemberIDs runs the cache-first read for one group's active
// member user IDs.
//
// Sequence:
//  1. Validate groupID (fail fast before any I/O).
//  2. GET group:members:summaries:{groupID}. Hit + valid JSON → filter
//     records with status == 1 (ACTIVE) and return their user_id values.
//  3. Miss / backend error / bad JSON → call GetGroupMembers and return
//     its user IDs (or its error, unchanged).
//  4. If excludeUserID is set, drop that id from the result.
//
// Cache writes are out of scope — group-messaging-service owns the write path.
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
		ids = filterNonEmpty(list)
	}
	return withoutUserID(ids, excludeUserID), nil
}

// ListUserGroups runs the cache-first read for one user's groups
// (active and inactive).
//
// Sequence:
//  1. Validate userID (fail fast before any I/O).
//  2. GET user:groups:{userID}. Hit + valid structured JSON → return
//     entries (an empty array "[]" is a negative-cache hit — do NOT gRPC).
//     Legacy []string payload is treated as a miss.
//  3. Miss / backend error / bad JSON → call ListUserGroups and return
//     its rows (or its error, unchanged).
//
// Cache writes are out of scope — group-messaging-service owns the write path.
func (s *Service) ListUserGroups(ctx context.Context, userID string) ([]group.UserGroup, error) {
	if userID == "" {
		return nil, ErrEmptyUserID
	}
	if cached, hit := fetchUserGroups(ctx, s.cache, keys.UserGroups(userID)); hit {
		return cached, nil
	}
	groups, err := s.client.ListUserGroups(ctx, userID)
	if err != nil {
		return nil, err
	}
	if groups == nil {
		return []group.UserGroup{}, nil
	}
	return groups, nil
}

// ListUserActiveGroups returns active group IDs only.
func (s *Service) ListUserActiveGroups(ctx context.Context, userID string) ([]string, error) {
	groups, err := s.ListUserGroups(ctx, userID)
	if err != nil {
		return nil, err
	}
	return group.ActiveGroupIDs(groups), nil
}

// GetUserGroupsVersion runs the cache-first read for one user's groups
// version.
//
// Sequence:
//  1. Validate userID (fail fast before any I/O).
//  2. GET user:groups:version:{userID}. Hit → return the plain string
//     (TimeUUID or "-" sentinel is a valid negative-cache hit).
//  3. Miss / backend error → call GetUserGroupsVersion and return its
//     version (or its error, unchanged).
//
// Cache writes are out of scope — group-messaging-service owns the write path.
func (s *Service) GetUserGroupsVersion(ctx context.Context, userID string) (string, error) {
	if userID == "" {
		return "", ErrEmptyUserID
	}
	if version, hit := fetchUserGroupsVersion(ctx, s.cache, keys.UserGroupsVersion(userID)); hit {
		return version, nil
	}
	return s.client.GetUserGroupsVersion(ctx, userID)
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

// fetchMemberIDs reads the JSON array of member summaries at key and
// returns user IDs with status == ACTIVE (1). Cache errors or invalid
// JSON degrade to a miss so the caller falls through to gRPC.
func fetchMemberIDs(ctx context.Context, c port.Cache, key string) ([]string, bool) {
	raw, found, err := c.Get(ctx, key)
	if err != nil || !found {
		return nil, false
	}
	var summaries []cachedMemberSummary
	if err := json.Unmarshal(raw, &summaries); err != nil {
		return nil, false
	}
	ids := make([]string, 0, len(summaries))
	for _, m := range summaries {
		if m.Status == memberStatusActive && m.UserID != "" {
			ids = append(ids, m.UserID)
		}
	}
	return ids, true
}

// fetchUserGroups reads the JSON array of user-group rows at key.
// Cache errors, invalid JSON, legacy []string shape, or a row with a
// zero joined_at degrade to a miss so the caller falls through to
// gRPC. An empty JSON array "[]" is a valid negative-cache hit.
func fetchUserGroups(ctx context.Context, c port.Cache, key string) ([]group.UserGroup, bool) {
	raw, found, err := c.Get(ctx, key)
	if err != nil || !found {
		return nil, false
	}
	var entries []cachedUserGroup
	if err := json.Unmarshal(raw, &entries); err != nil {
		// Legacy cache wrote ["g1","g2"] — treat as miss.
		return nil, false
	}
	out := make([]group.UserGroup, 0, len(entries))
	for _, e := range entries {
		if e.JoinedAt.IsZero() {
			return nil, false
		}
		if e.GroupID == "" {
			continue
		}
		out = append(out, group.UserGroup{
			GroupID:   e.GroupID,
			IsActive:  e.IsActive,
			CreatedBy: e.CreatedBy,
			JoinedAt:  formatJoinedAt(e.JoinedAt),
		})
	}
	return out, true
}

func formatJoinedAt(t time.Time) string {
	return t.UTC().Format(time.RFC3339Nano)
}

func filterNonEmpty(ids []string) []string {
	out := make([]string, 0, len(ids))
	for _, id := range ids {
		if id == "" {
			continue
		}
		out = append(out, id)
	}
	return out
}

// fetchUserGroupsVersion reads the plain Redis string at key. Cache
// errors or missing keys degrade to a miss so the caller falls through
// to gRPC. A present value of "-" is a valid hit (no Cassandra row).
func fetchUserGroupsVersion(ctx context.Context, c port.Cache, key string) (string, bool) {
	raw, found, err := c.Get(ctx, key)
	if err != nil || !found {
		return "", false
	}
	return string(raw), true
}

var _ GroupInfoService = (*Service)(nil)
