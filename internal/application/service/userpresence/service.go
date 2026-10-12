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
	"fmt"
	"time"

	"socket-gateway-service/internal/application/cache/keys"
	"socket-gateway-service/internal/application/port"
	"socket-gateway-service/internal/domain/presence"
)

// UserPresenceService is the reusable surface for presence lookups.
// The interface exists so future consumers depend on the abstraction
// (and so a stub can be injected in tests once those land).
type UserPresenceService interface {
	GetUserPresence(ctx context.Context, userID string) (presence.UserPresence, error)

	// GetUsersPresenceMany is the batch form of GetUserPresence: the
	// same 3-step fallback (SCARD → last-seen GET → gRPC) but with
	// pipelined/batched I/O. Empty userIDs returns an empty non-nil
	// map with no I/O.
	GetUsersPresenceMany(ctx context.Context, userIDs []string) (map[string]presence.UserPresence, error)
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

// GetUsersPresenceMany resolves presence for many users using the same
// 3-step order as GetUserPresence, batched:
//
//  1. SetCardinalityMany (pipelined SCARD) — online users resolved.
//  2. GetMany (pipelined GET) for offline users' last-seen cache.
//  3. AreUsersOnline (batched gRPC) for remaining misses / malformed.
//
// Cache backend errors on steps 1–2 propagate (same as single-user);
// only malformed last-seen values fall through to gRPC.
func (s *Service) GetUsersPresenceMany(ctx context.Context, userIDs []string) (map[string]presence.UserPresence, error) {
	if len(userIDs) == 0 {
		return make(map[string]presence.UserPresence), nil
	}

	result := make(map[string]presence.UserPresence, len(userIDs))

	// Deduplicate while preserving first-seen order for stable results.
	unique := make([]string, 0, len(userIDs))
	seen := make(map[string]struct{}, len(userIDs))
	for _, uid := range userIDs {
		if uid == "" {
			return nil, presence.ErrEmptyUserID
		}
		if _, ok := seen[uid]; ok {
			continue
		}
		seen[uid] = struct{}{}
		unique = append(unique, uid)
	}

	// Step 1 — batch SCARD via pipeline.
	scardKeys := make([]string, len(unique))
	for i, uid := range unique {
		scardKeys[i] = keys.PresenceDevicesOnline(uid)
	}

	counts, err := s.cache.SetCardinalityMany(ctx, scardKeys)
	if err != nil {
		return nil, err
	}

	offlineUserIDs := make([]string, 0)
	now := nowUnixMs()

	for i, uid := range unique {
		fmt.Println("GetUsersPresenceMany>>>>", counts[scardKeys[i]], scardKeys[i])
		count := counts[scardKeys[i]]
		if count > 0 {
			result[uid] = presence.UserPresence{
				IsOnline:      true,
				OnlineDevices: count,
				LastSeenAt:    now,
			}
		} else {
			offlineUserIDs = append(offlineUserIDs, uid)
		}
	}

	if len(offlineUserIDs) == 0 {
		return result, nil
	}

	// Step 2 — batch GET for offline users' last-seen.
	lastSeenKeys := make([]string, len(offlineUserIDs))
	for i, uid := range offlineUserIDs {
		lastSeenKeys[i] = keys.PresenceLastSeen(uid)
	}

	cached, err := s.cache.GetMany(ctx, lastSeenKeys)
	if err != nil {
		return nil, err
	}

	needFallback := make([]string, 0)
	for i, uid := range offlineUserIDs {
		raw, ok := cached[lastSeenKeys[i]]
		if ok {
			if ts, valid := parseLastSeen(raw); valid {
				result[uid] = presence.UserPresence{
					IsOnline:      false,
					OnlineDevices: 0,
					LastSeenAt:    ts,
				}
				continue
			}
		}
		needFallback = append(needFallback, uid)
	}

	if len(needFallback) == 0 {
		return result, nil
	}

	// Step 3 — batch gRPC fallback.
	fallbackResults, err := s.client.AreUsersOnline(ctx, needFallback)
	if err != nil {
		return nil, err
	}
	for uid, resp := range fallbackResults {
		result[uid] = presence.UserPresence{
			IsOnline:      resp.Online,
			OnlineDevices: int64(resp.DeviceCount),
			LastSeenAt:    resp.LastSeenAt,
		}
	}

	return result, nil
}

// nowUnixMs is extracted so tests in a future phase can stub time.
// Using time.Now().UnixMilli() everywhere keeps every gateway-side
// timestamp in the same base — see Phase 5/6 heartbeat for the
// existing precedent.
func nowUnixMs() int64 { return time.Now().UnixMilli() }
