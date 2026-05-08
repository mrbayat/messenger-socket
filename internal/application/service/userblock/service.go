// Package userblock is the application-layer service that exposes a
// user's blocked-users set for chat filtering. Cache-only this phase:
// Redis is the single source, populated by an upstream service that
// owns the block graph. A miss reads as an empty set, never an error.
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
}

// Service is the canonical implementation. Stateless beyond the
// injected cache port — concurrent callers are independent.
//
// Future optimization seam: if profiling shows IsBlocked is a hotspot
// (likely once chat-filtering is wired up on every inbound message),
// add a short-TTL in-process LRU keyed by blockerID inside Service —
// no API change required. Not implemented now: staleness risk and
// "premature optimization" both apply until profiling says otherwise.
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
// One Redis round-trip. JSON unmarshal happens directly into a slice
// of domain records (no reflection beyond what encoding/json uses);
// the result map is pre-sized to len(records) to avoid growth
// allocations during fill.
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
	var records []block.UserBlockRecord
	if err := json.Unmarshal(raw, &records); err != nil {
		return nil, fmt.Errorf("userblock: corrupt cache for %s: %w", userID, err)
	}
	set := make(map[string]struct{}, len(records))
	for _, r := range records {
		if r.IsActive {
			set[r.BlockedID] = struct{}{}
		}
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
