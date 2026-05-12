// Package usergroups is the application-layer service that resolves
// group membership for the gateway. Read-through pattern: try Redis
// first; on cache miss, fall back to the user-groups gRPC client.
//
// Onion: depends only on application ports (Cache, UserGroupsClient)
// and the centralised cache-key builder. The Redis driver and the
// gRPC stub live behind their respective ports and never cross this
// boundary. Mirror of internal/application/service/account/service.go
// in shape; differs only on cache-error policy — see GetGroupMembers.
package usergroups

import (
	"context"
	"errors"
	"fmt"

	"github.com/matfa/api-gateway-websocket/internal/application/cache/keys"
	"github.com/matfa/api-gateway-websocket/internal/application/port"
	"github.com/matfa/api-gateway-websocket/internal/domain/group"
)

// ErrEmptyGroupID and ErrEmptyUserID are surfaced for empty inputs
// — fail-fast before any I/O. Defined as sentinels so callers can
// branch on them via errors.Is.
var (
	ErrEmptyGroupID = errors.New("usergroups: empty group id")
	ErrEmptyUserID  = errors.New("usergroups: empty user id")
)

// UserGroupsService is the reusable application-layer surface for
// group-membership reads. Interface defined so future use cases can
// depend on the abstraction (and so a stub can be injected in tests
// once those land).
//
// The returned set is map[string]struct{} for two reasons:
//   - O(1) membership check via `_, ok := set[userID]` — used on the
//     permission-validation and broadcast-routing hot paths.
//   - Minimal allocation footprint: struct{} is zero-sized, so the
//     map header + entries are the only real cost (no per-value
//     bytes). A []string would force callers to O(N) scans; a custom
//     Set wrapper would add ceremony without behavior to encapsulate.
type UserGroupsService interface {
	// GetGroupMembers returns the set of userIDs in the group.
	// Returns a non-nil empty map for a group with no members so
	// callers can call len() without a nil check.
	GetGroupMembers(ctx context.Context, groupID string) (map[string]struct{}, error)

	// IsUserMemberOfGroup composes GetGroupMembers — no duplicate
	// cache / gRPC round-trip path.
	IsUserMemberOfGroup(ctx context.Context, userID, groupID string) (bool, error)
}

// Service is the canonical implementation. Cache-first orchestration
// inline; a Strategy struct would add indirection without earning it.
type Service struct {
	cache  port.Cache
	client port.UserGroupsClient
}

// NewService wires the service from its two dependencies. Both come
// from existing infrastructure adapters via DI — no new transport
// code lives here.
func NewService(cache port.Cache, client port.UserGroupsClient) *Service {
	return &Service{cache: cache, client: client}
}

// GetGroupMembers reads group membership via cache-aside.
//
// Sequence:
//  1. Validate groupID (fail fast before any I/O).
//  2. HGETALL the group's membership Hash. Hit (non-empty) → return.
//  3. Cache miss (empty result, no error) → fall back to the gRPC
//     client. Return whatever it returns.
//
// Cache-error policy (Strategy A): a transport-level cache error
// PROPAGATES; it does NOT fall through to gRPC. Group membership
// drives security-sensitive checks (broadcast targeting, permission
// gates); silently masking a Redis outage by amplifying load on the
// gRPC service is worse than failing fast and letting the caller
// decide. This differs from account.Service's swallow-and-fall-
// through policy, which is appropriate for read-only config but not
// for membership.
//
// Cache write-back after a successful gRPC fallback is OUT OF SCOPE
// this phase — it lands when the data-producing flows (Kafka
// group-membership-changed consumer) wire up the invalidation hook.
func (s *Service) GetGroupMembers(ctx context.Context, groupID string) (map[string]struct{}, error) {
	if groupID == "" {
		return nil, ErrEmptyGroupID
	}

	cached, err := s.cache.HGetAll(ctx, keys.GroupMembers(groupID))
	if err != nil {
		return nil, fmt.Errorf("usergroups: cache hgetall: %w", err)
	}
	if len(cached) > 0 {
		return hashKeysToSet(cached), nil
	}

	members, err := s.client.GetGroupUsers(ctx, groupID)
	if err != nil {
		return nil, fmt.Errorf("usergroups: grpc GetGroupUsers: %w", err)
	}
	return membersToSet(members), nil
}

// IsUserMemberOfGroup reports whether userID belongs to groupID.
// Composes GetGroupMembers so the read happens exactly once per
// call — no duplicated cache / gRPC path.
func (s *Service) IsUserMemberOfGroup(ctx context.Context, userID, groupID string) (bool, error) {
	if userID == "" {
		return false, ErrEmptyUserID
	}
	// groupID emptiness is enforced by GetGroupMembers — no double-check here.
	set, err := s.GetGroupMembers(ctx, groupID)
	if err != nil {
		return false, err
	}
	_, ok := set[userID]
	return ok, nil
}

// hashKeysToSet converts an HGETALL result (field → value) into a
// keys-only set. Pre-sizes to len(h) to avoid map-grow rehashing on
// the hot path; the values (currently roles) are discarded by this
// phase's contract.
func hashKeysToSet(h map[string]string) map[string]struct{} {
	out := make(map[string]struct{}, len(h))
	for k := range h {
		out[k] = struct{}{}
	}
	return out
}

// membersToSet converts the gRPC response slice into the same
// keys-only set shape. Defensive against empty UserIDs in the
// upstream payload — skip rather than seed an invalid empty-string
// member.
func membersToSet(users []group.GroupUser) map[string]struct{} {
	out := make(map[string]struct{}, len(users))
	for _, u := range users {
		if u.UserID == "" {
			continue
		}
		out[u.UserID] = struct{}{}
	}
	return out
}
