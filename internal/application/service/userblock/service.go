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

	// IsEitherBlockedMany checks block relationships between the
	// viewer and each of the target users. Returns map[targetUserID]bool
	// where true means at least one direction of blocking exists.
	// Empty targetUserIDs returns an empty non-nil map with no I/O.
	// One Redis round-trip via SMembersBatch regardless of N.
	IsEitherBlockedMany(ctx context.Context, viewerUserID string, targetUserIDs []string) (map[string]bool, error)

	// IsBlockedByMany reports, for each target, whether that target
	// has blocked the viewer. One direction only — whether the viewer
	// blocked a target is NOT considered. Returns map[targetUserID]bool.
	// Empty targetUserIDs returns an empty non-nil map with no I/O.
	// One Redis round-trip via SMembersBatch regardless of N.
	IsBlockedByMany(ctx context.Context, viewerUserID string, targetUserIDs []string) (map[string]bool, error)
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

// IsEitherBlockedMany reports, for each target, whether viewer has
// blocked that target OR that target has blocked the viewer.
//
// One Redis round-trip: SMembersBatch on the viewer's block set plus
// every target's block set, then in-process membership checks. Self
// targets (viewer == target) are reported as false without a special
// Redis key — a user can't block themselves in this model.
func (s *Service) IsEitherBlockedMany(ctx context.Context, viewerUserID string, targetUserIDs []string) (map[string]bool, error) {
	if viewerUserID == "" {
		return nil, block.ErrEmptyUserID
	}
	if len(targetUserIDs) == 0 {
		return make(map[string]bool), nil
	}

	result := make(map[string]bool, len(targetUserIDs))

	// Collect unique non-empty, non-self targets that need Redis.
	realTargets := make([]string, 0, len(targetUserIDs))
	seen := make(map[string]struct{}, len(targetUserIDs))
	for _, tid := range targetUserIDs {
		if tid == "" {
			return nil, block.ErrEmptyUserID
		}
		if tid == viewerUserID {
			result[tid] = false
			continue
		}
		if _, ok := seen[tid]; ok {
			continue
		}
		seen[tid] = struct{}{}
		realTargets = append(realTargets, tid)
	}

	if len(realTargets) == 0 {
		return result, nil
	}

	// keys[0] = viewer; keys[1..] = each real target.
	batchKeys := make([]string, 0, len(realTargets)+1)
	batchKeys = append(batchKeys, keys.UserBlockList(viewerUserID))
	for _, tid := range realTargets {
		batchKeys = append(batchKeys, keys.UserBlockList(tid))
	}

	sets, err := s.cache.SMembersBatch(ctx, batchKeys)
	if err != nil {
		return nil, err
	}

	viewerBlocked := make(map[string]struct{}, len(sets[0]))
	for _, m := range sets[0] {
		viewerBlocked[m] = struct{}{}
	}

	for i, tid := range realTargets {
		_, viewerBlocksTarget := viewerBlocked[tid]
		targetBlocksViewer := slices.Contains(sets[i+1], viewerUserID)
		result[tid] = viewerBlocksTarget || targetBlocksViewer
	}

	return result, nil
}

// IsBlockedByMany reports, for each target, whether that target has
// blocked the viewer (viewer ∈ block:user:{target}). The viewer's own
// block set is never read.
//
// One Redis round-trip: SMembersBatch on every target's block set,
// then in-process membership checks. Self targets are reported as
// false without a Redis key; duplicates are looked up once.
func (s *Service) IsBlockedByMany(ctx context.Context, viewerUserID string, targetUserIDs []string) (map[string]bool, error) {
	if viewerUserID == "" {
		return nil, block.ErrEmptyUserID
	}
	if len(targetUserIDs) == 0 {
		return make(map[string]bool), nil
	}

	result := make(map[string]bool, len(targetUserIDs))

	realTargets := make([]string, 0, len(targetUserIDs))
	seen := make(map[string]struct{}, len(targetUserIDs))
	for _, tid := range targetUserIDs {
		if tid == "" {
			return nil, block.ErrEmptyUserID
		}
		if tid == viewerUserID {
			result[tid] = false
			continue
		}
		if _, ok := seen[tid]; ok {
			continue
		}
		seen[tid] = struct{}{}
		realTargets = append(realTargets, tid)
	}

	if len(realTargets) == 0 {
		return result, nil
	}

	batchKeys := make([]string, len(realTargets))
	for i, tid := range realTargets {
		batchKeys[i] = keys.UserBlockList(tid)
	}

	sets, err := s.cache.SMembersBatch(ctx, batchKeys)
	if err != nil {
		return nil, err
	}

	for i, tid := range realTargets {
		result[tid] = slices.Contains(sets[i], viewerUserID)
	}

	return result, nil
}
