// Package userpresence is the application-layer service that answers
// "is this user online, and when were they last seen?". Cache-first:
//
//  1. SCARD presence:{userID} — any online devices? → return online now.
//  2. GET   presence:last_seen:{userID} — cached last-seen? → return offline.
//  3. Fall back to the user-presence gRPC client.
//
// Onion: depends only on the application Cache port and the
// UserPresenceClient port (Phase 5). Neither the Redis driver nor the
// gRPC stack crosses this boundary.
//
// Future optimization seam (NOT implemented): the two-Redis-round-trip
// path (offline + cached last-seen) can be collapsed to one with a
// small Lua script that runs SCARD followed by GET inside Redis. Worth
// it only if profiling shows the second round-trip is in the way;
// premature now.
package userpresence

import (
	"context"
	"time"

	"github.com/matfa/api-gateway-websocket/internal/application/cache/keys"
	"github.com/matfa/api-gateway-websocket/internal/application/port"
	"github.com/matfa/api-gateway-websocket/internal/domain/presence"
)

// UserPresenceService is the reusable surface for presence lookups.
// The interface exists so future consumers depend on the abstraction
// (and so a stub can be injected in tests once those land).
type UserPresenceService interface {
	GetUserPresence(ctx context.Context, userID string) (presence.UserPresence, error)
}

// Service is the canonical implementation. Stateless beyond the
// injected dependencies.
type Service struct {
	cache  port.Cache
	client port.UserPresenceClient
}

// NewService wires the service from its two ports.
func NewService(cache port.Cache, client port.UserPresenceClient) *Service {
	return &Service{cache: cache, client: client}
}

// GetUserPresence resolves the user's presence using the strict
// 3-step order documented at the package level.
//
// Errors from the cache backend on Step 1 are surfaced verbatim — a
// dead Redis is a real problem and we don't want to hide it behind a
// gRPC fallback. Errors on Step 2 are also surfaced (same reason);
// only a malformed VALUE at Step 2 falls through, because that's a
// data-shape problem the next step can recover from.
func (s *Service) GetUserPresence(ctx context.Context, userID string) (presence.UserPresence, error) {
	if userID == "" {
		return presence.UserPresence{}, presence.ErrEmptyUserID
	}

	// Step 1 — online-devices set.
	count, err := s.cache.SetCardinality(ctx, keys.PresenceDevicesOnline(userID))
	if err != nil {
		return presence.UserPresence{}, err
	}
	if count > 0 {
		return presence.UserPresence{
			IsOnline:      true,
			OnlineDevices: count,
			LastSeenAt:    nowUnixMs(),
		}, nil
	}

	// Step 2 — cached last-seen.
	raw, found, err := s.cache.Get(ctx, keys.PresenceLastSeen(userID))
	if err != nil {
		return presence.UserPresence{}, err
	}
	if found {
		if ts, ok := parseLastSeen(raw); ok {
			return presence.UserPresence{
				IsOnline:      false,
				OnlineDevices: 0,
				LastSeenAt:    ts,
			}, nil
		}
		// Malformed cache value: fall through to gRPC rather than
		// fail the whole query. A future logger phase will surface
		// this as a corruption signal.
	}

	// Step 3 — gRPC fallback. Reuses the existing UserPresenceClient
	// from Phase 5; no new gRPC code lives here. The proto field is
	// already int64 milliseconds (Phase 12 added it), so no string
	// parsing is needed at this seam.
	resp, err := s.client.IsUserOnline(ctx, presence.IsUserOnlineRequest{UserID: userID})
	if err != nil {
		return presence.UserPresence{}, err
	}
	return presence.UserPresence{
		IsOnline:      resp.Online,
		OnlineDevices: int64(resp.DeviceCount),
		LastSeenAt:    resp.LastSeenAt,
	}, nil
}

// nowUnixMs is extracted so tests in a future phase can stub time.
// Using time.Now().UnixMilli() everywhere keeps every gateway-side
// timestamp in the same base — see Phase 5/6 heartbeat for the
// existing precedent.
func nowUnixMs() int64 { return time.Now().UnixMilli() }
