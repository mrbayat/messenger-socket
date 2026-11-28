// Package groupinfo is the application-layer orchestration for group
// reads. Cache-first on group:members:summaries:{groupID} and
// user:groups:{userID} (JSON strings), gRPC fallback via
// GroupInternalClient.
//
// Onion: depends only on application ports (Cache, GroupInternalClient).
// No infrastructure imports.
package groupinfo

import (
	"context"
	"encoding/json"

	"socket-gateway-service/internal/application/cache/keys"
	"socket-gateway-service/internal/application/port"
)

const memberStatusActive int16 = 1

type cachedMemberSummary struct {
	UserID string `json:"user_id"`
	Role   int16  `json:"role"`
	Status int16  `json:"status"`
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

	// ListUserActiveGroups returns active, non-deleted group ids for
	// one user. Cache-first on user:groups:{userID} (JSON array);
	// miss falls through to GroupInternalClient.ListUserActiveGroups.
	// Empty slice (never nil on success) when the user has no groups.
	ListUserActiveGroups(ctx context.Context, userID string) ([]string, error)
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

// ListUserActiveGroups runs the cache-first read for one user's
// active group ids.
//
// Sequence:
//  1. Validate userID (fail fast before any I/O).
//  2. GET user:groups:{userID}. Hit + valid JSON → return []string
//     (an empty array "[]" is a negative-cache hit — do NOT gRPC).
//  3. Miss / backend error / bad JSON → call ListUserActiveGroups and
//     return its ids (or its error, unchanged).
//
// Cache writes are out of scope — group-messaging-service owns the write path.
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

// fetchActiveGroupIDs reads the JSON array of group IDs at key. Cache
// errors or invalid JSON degrade to a miss so the caller falls through
// to gRPC. An empty JSON array "[]" is a valid negative-cache hit.
func fetchActiveGroupIDs(ctx context.Context, c port.Cache, key string) ([]string, bool) {
	raw, found, err := c.Get(ctx, key)
	if err != nil || !found {
		return nil, false
	}
	var ids []string
	if err := json.Unmarshal(raw, &ids); err != nil {
		return nil, false
	}
	out := make([]string, 0, len(ids))
	for _, id := range ids {
		if id == "" {
			continue
		}
		out = append(out, id)
	}
	return out, true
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

var _ GroupInfoService = (*Service)(nil)
