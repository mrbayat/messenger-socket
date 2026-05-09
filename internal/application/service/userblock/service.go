// Package userblock is the application-layer service that exposes a
// user's blocked-users set for chat filtering, plus an
// either-direction block check used on every privacy-sensitive socket
// event. Cache-only this phase: Redis is the single source, populated
// by an upstream service that owns the block graph. A miss reads as
// an empty set, never an error.
//
// Onion: depends on the application Cache port and on block-domain
// types only. The Redis driver and JSON codec details live behind the
// cache adapter and never cross this boundary.
package userblock

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/matfa/api-gateway-websocket/internal/application/cache/keys"
	"github.com/matfa/api-gateway-websocket/internal/application/port"
	"github.com/matfa/api-gateway-websocket/internal/domain/block"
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
// userID. Only records with IsActive == true are included. The
// returned map is always non-nil — callers can do membership lookups
// without nil checks even on cache miss / empty list.
//
// One Redis round-trip. JSON unmarshal happens inside parseBlockedSet
// (shared with IsEitherBlocked); the result map is pre-sized by the
// helper to avoid growth allocations during fill.
func (s *Service) ListBlockedUsers(ctx context.Context, userID string) (map[string]struct{}, error) {
	if userID == "" {
		return nil, block.ErrEmptyUserID
	}
	raw, found, err := s.cache.Get(ctx, keys.UserBlockList(userID))
	if err != nil {
		return nil, err
	}
	if !found {
		// Always return non-nil so callers' membership checks just work.
		return map[string]struct{}{}, nil
	}
	set, err := parseBlockedSet(raw)
	if err != nil {
		return nil, fmt.Errorf("userblock: corrupt cache for %s: %w", userID, err)
	}
	return set, nil
}

// IsBlocked reports whether blockerID has blocked blockedID. Composes
// ListBlockedUsers (one Redis round-trip) and does an O(1) map
// lookup. Errors propagate verbatim — never silently false.
func (s *Service) IsBlocked(ctx context.Context, blockerID, blockedID string) (bool, error) {
	if blockedID == "" {
		return false, block.ErrEmptyBlockedID
	}
	// blockerID's emptiness is enforced by ListBlockedUsers (it is the
	// userID arg there), so we don't double-check here.
	set, err := s.ListBlockedUsers(ctx, blockerID)
	if err != nil {
		return false, err
	}
	_, ok := set[blockedID]
	return ok, nil
}

// IsEitherBlocked reports whether userA has blocked userB OR userB
// has blocked userA.
//
// Single Redis round-trip via MGET on both block-list keys, followed
// by two in-process map lookups. Picked over (a) sequential
// IsBlocked × 2 [worst case 2 RTTs] and (b) parallel IsBlocked × 2
// via errgroup [goroutine + scheduling overhead per call] because
// this method runs on every message / typing / presence event — 1 RT
// is meaningfully better than 2, and goroutines cost more than they
// save for a fast scalar GET.
//
// Edge cases:
//   - Empty userID on either side → ErrEmptyUserID.
//   - userA == userB → (false, nil). A user can't block themselves
//     in this model; nothing to check.
//   - Both keys cache-miss → (false, nil). Matches ListBlockedUsers'
//     "miss = empty set" contract.
//   - One side parses cleanly and confirms a block → (true, nil) —
//     even if the other side's payload is corrupt.
//   - Both sides had data and both failed to parse → propagate the
//     parse error. A clean miss + a parse failure on the other side
//     is NOT a global failure; we return (false, nil).
func (s *Service) IsEitherBlocked(ctx context.Context, userA, userB string) (bool, error) {
	if userA == "" || userB == "" {
		return false, block.ErrEmptyUserID
	}
	if userA == userB {
		return false, nil
	}

	raws, err := s.cache.MGet(ctx, []string{
		keys.UserBlockList(userA),
		keys.UserBlockList(userB),
	})
	if err != nil {
		return false, err
	}

	blockedAB, errA := parseAndContains(raws[0], userB)
	if errA == nil && blockedAB {
		return true, nil
	}
	blockedBA, errB := parseAndContains(raws[1], userA)
	if errB == nil && blockedBA {
		return true, nil
	}

	// Neither side confirmed a block. If BOTH sides had data and BOTH
	// failed to parse, surface the corruption — we have no answer.
	// Any other combination (clean miss + parse failure, two clean
	// reads with no match, etc.) is a definitive "no block found".
	if errA != nil && errB != nil {
		return false, fmt.Errorf("userblock: corrupt cache for both %s and %s: %w", userA, userB, errA)
	}
	return false, nil
}

// parseBlockedSet is the single source of truth for the cache's JSON
// payload shape. Both ListBlockedUsers and IsEitherBlocked consume
// it; if the upstream contract ever changes, this is the only place
// to touch.
//
// Returns a pre-sized set keyed by BlockedID, filtered to
// IsActive == true.
func parseBlockedSet(raw []byte) (map[string]struct{}, error) {
	var records []block.UserBlockRecord
	if err := json.Unmarshal(raw, &records); err != nil {
		return nil, err
	}
	set := make(map[string]struct{}, len(records))
	for _, r := range records {
		if r.IsActive {
			set[r.BlockedID] = struct{}{}
		}
	}
	return set, nil
}

// parseAndContains is the small composition IsEitherBlocked needs:
// "is target a member of the blocked set encoded in raw?". Returns
// (false, nil) for a clean miss (raw == nil) so the caller can
// distinguish "no data" from "had data but parse failed".
func parseAndContains(raw []byte, target string) (bool, error) {
	if raw == nil {
		return false, nil
	}
	set, err := parseBlockedSet(raw)
	if err != nil {
		return false, err
	}
	_, ok := set[target]
	return ok, nil
}
