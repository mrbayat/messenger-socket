// Package userblock is the application-layer service that exposes a
// user's blocked-users set for chat filtering, plus an
// either-direction block check used on every privacy-sensitive socket
// event. Cache-only this phase: Redis is the single source, populated
// by an upstream service that owns the block graph. A miss reads as
// an empty set, never an error.
//
// The cache stores each user's blocks as a Redis SET (key
// block:user:{userID}) whose members are the blocked user IDs. Reads
// are pure SET membership lookups — no JSON payload, no per-record
// active flag (only active blocks are members of the SET).
//
// Onion: depends on the application Cache port and on block-domain
// types only. The Redis driver details live behind the cache adapter
// and never cross this boundary.
package userblock

import (
	"context"
	"slices"

	"socket-gateway-service/internal/application/cache/keys"
	"socket-gateway-service/internal/application/port"
	"socket-gateway-service/internal/domain/block"
)

// UserBlockService is the reusable surface for "is user X blocked by
// user Y?" lookups. The interface exists so future consumers depend on
// the abstraction (and so a stub can be injected in tests once those
// land).
type UserBlockService interface {
	ListBlockedUsers(ctx context.Context, userID string) (map[string]struct{}, error)
	IsBlocked(ctx context.Context, blockerID, blockedID string) (bool, error)

	// IsEitherBlocked reports whether userA has blocked userB OR userB
	// has blocked userA. Symmetric: argument order does not matter.
	// Hot path of every privacy-sensitive socket event (message,
	// typing, presence) — implementation does at most one Redis
	// round-trip.
	IsEitherBlocked(ctx context.Context, userA, userB string) (bool, error)
}

// Service is the canonical implementation. Stateless beyond the
// injected cache port — concurrent callers are independent.
//
// Future optimization seam: an in-process LRU keyed by userID with a
// short TTL would collapse most calls to zero Redis hits for hot
// users, both for ListBlockedUsers and for IsEitherBlocked. Not
// implemented now: staleness risk is real for a privacy gate, and
// premature without profiling.
type Service struct {
	cache port.Cache
}

// NewService wires the service from its single dependency.
func NewService(cache port.Cache) *Service {
	return &Service{cache: cache}
}

// ListBlockedUsers returns the set of user-ids currently blocked by
// userID. The returned map is always non-nil — callers can do
// membership lookups without nil checks even on cache miss / empty
// set.
//
// One Redis round-trip (SMEMBERS). A missing key yields an empty
// slice, so the "miss = empty set" contract holds without a special
// case. The result map is pre-sized to the member count to avoid
// growth allocations during fill.
func (s *Service) ListBlockedUsers(ctx context.Context, userID string) (map[string]struct{}, error) {
	if userID == "" {
		return nil, block.ErrEmptyUserID
	}
	members, err := s.cache.SMembers(ctx, keys.UserBlockList(userID))
	if err != nil {
		return nil, err
	}
	set := make(map[string]struct{}, len(members))
	for _, m := range members {
		set[m] = struct{}{}
	}
	return set, nil
}

// IsBlocked reports whether blockerID has blocked blockedID. A single
// Redis round-trip (SISMEMBER) — O(1) server-side membership check,
// no full-set transfer. Errors propagate verbatim — never silently
// false.
func (s *Service) IsBlocked(ctx context.Context, blockerID, blockedID string) (bool, error) {
	if blockerID == "" {
		return false, block.ErrEmptyUserID
	}
	if blockedID == "" {
		return false, block.ErrEmptyBlockedID
	}
	return s.cache.SIsMember(ctx, keys.UserBlockList(blockerID), blockedID)
}

// IsEitherBlocked reports whether userA has blocked userB OR userB
// has blocked userA.
//
// Single Redis round-trip via SMembersBatch on both block-set keys,
// followed by two in-process membership lookups. Picked over (a)
// sequential SISMEMBER × 2 [worst case 2 RTTs] and (b) parallel
// SISMEMBER × 2 via errgroup [goroutine + scheduling overhead per
// call] because this method runs on every message / typing / presence
// event — 1 RT is meaningfully better than 2, and goroutines cost
// more than they save for a fast SET read.
//
// Edge cases:
//   - Empty userID on either side → ErrEmptyUserID.
//   - userA == userB → (false, nil). A user can't block themselves
//     in this model; nothing to check.
//   - Both keys cache-miss → (false, nil). SMembersBatch returns
//     empty slices for missing keys, matching ListBlockedUsers'
//     "miss = empty set" contract.
func (s *Service) IsEitherBlocked(ctx context.Context, userA, userB string) (bool, error) {
	if userA == "" || userB == "" {
		return false, block.ErrEmptyUserID
	}
	if userA == userB {
		return false, nil
	}

	sets, err := s.cache.SMembersBatch(ctx, []string{
		keys.UserBlockList(userA),
		keys.UserBlockList(userB),
	})
	if err != nil {
		return false, err
	}

	// Linear scans over the two member slices — they come straight off
	// SMEMBERS and are expected to be small, so a map build would cost
	// more than it saves for two single-target lookups.
	if slices.Contains(sets[0], userB) || slices.Contains(sets[1], userA) {
		return true, nil
	}
	return false, nil
}
