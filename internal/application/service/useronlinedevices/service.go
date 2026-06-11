// Package useronlinedevices is the gateway's Redis-backed registry
// of currently-CONNECTED device IDs per user. The registry is
// ephemeral and gateway-owned: populated on successful IDENTIFY
// (SADD + TTL refresh), pruned on socket disconnect (SREM), and
// consumed by future features that route based on real-time
// connection state ("which of user X's devices are online right
// now?").
//
// DISTINCT from the per-user registered-devices HASH at
// keys.UserDevices (user:{userID}:devices) — that key is the
// cross-service registration truth, owned by the signal-keys-
// service, persistent across sessions, and read by GET_MY_DEVICES
// / GET_MY_FULL_DEVICES. The two never overlap in lifecycle:
//
//	HASH (UserDevices)        — what devices the user OWNS
//	SET  (UserOnlineDevices)  — what devices the user has CONNECTED right now
//
// A consumer that needs "currently-online registered devices"
// intersects the two; this service NEVER touches the HASH and the
// HASH's writers never touch this SET.
//
// TTL POLICY (refresh-on-IDENTIFY):
//
//	Every AddDevice applies SADD + EXPIRE atomically — the EXPIRE
//	refreshes the key's TTL to userOnlineDevicesTTL on every
//	IDENTIFY, regardless of whether the SADD was a new add or a
//	no-op on an already-present member. So as long as the user
//	keeps reconnecting/IDENTIFY-ing, the SET stays alive
//	indefinitely; only if NO IDENTIFY happens for the full TTL
//	window does Redis auto-delete the key.
//
//	This is the safety net for ungraceful disconnects: sockets
//	that crash/get-killed/lose-network-partition before firing
//	the disconnect handler would otherwise leave stale entries
//	forever. The TTL bounds worst-case staleness to one TTL window
//	(currently 1 day). The same is true for the empty-set
//	auto-cleanup below — if a user disconnects ALL devices but
//	some SREMs failed, the TTL eventually reaps the leftovers.
//
//	RemoveDevice does NOT refresh the TTL — SREM is a pure
//	subtraction; the surviving members keep whatever TTL was last
//	set by the most recent AddDevice. This is correct: a user
//	disconnecting one device should not extend the SET's lifetime
//	for the remaining devices artificially.
//
// FAILURE POLICY (load-bearing): all methods are best-effort.
// AddDevice / RemoveDevice failures must NEVER break IDENTIFY or
// disconnect. The interface returns errors (so callers can log
// + emit metrics on chronic failure), but callers — the IDENTIFY
// + disconnect handlers — log + swallow them. Other features that
// read the registry tolerate it being slightly stale (the next
// IDENTIFY re-establishes the SADD + refreshes the TTL).
//
// REDIS-AUTO-DELETE OF EMPTY SETS: when SREM removes the last
// member, Redis automatically deletes the SET key (standard
// behavior for empty data-structure keys). The service does NOT
// issue a follow-up SCARD + DEL — that would be redundant work,
// open a TOCTOU race window, and add a round-trip. Server-side
// cleanup is the right tool.
//
// Onion: this package depends only on the application Cache port
// and the domain key-builder. Sarama / go-redis types never cross
// this boundary.
package useronlinedevices

import (
	"context"
	"time"

	"socket-gateway-service/internal/application/cache/keys"
	"socket-gateway-service/internal/application/port"
	"socket-gateway-service/pkg/logger"
)

// userOnlineDevicesTTL is the lifetime applied to every
// user:{userID}:online-devices SET by AddDevice (via SADD + EXPIRE
// pipelined into one round-trip). EXPIRE on every IDENTIFY
// refreshes this — long-connected users stay in the set
// indefinitely as long as they reconnect within the window;
// abandoned entries (ungraceful disconnect + missed SREM) auto-
// expire after the window.
//
// 24h chosen as a balance between:
//   - Long enough that NORMAL session patterns (mobile background,
//     desktop sleep + wake, network blips) don't lose the entry
//     between IDENTIFY refreshes.
//   - Short enough that abandoned entries from process crashes,
//     force-kills, or unhandled network partitions get cleaned
//     up within a bounded operator-recognizable window.
//
// Hardcoded as a package constant for simplicity — no deployment
// today needs to tune it. If a future deployment does, promote to
// a config field (mirror the activechatsession TTL pattern:
// env var → config struct → typed alias → Wire-injected).
const userOnlineDevicesTTL = 1 * time.Hour

// UserOnlineDevicesService is the reusable surface every consumer
// uses for online-device tracking. Three methods today; the
// interface is fixed so future consumers can mock/stub easily.
//
// All methods are safe for concurrent use (the underlying
// port.Cache adapter handles concurrency).
type UserOnlineDevicesService interface {
	// AddDevice records that deviceID is now online for userID.
	// Idempotent: SADD on an existing member is a server-side
	// no-op. Returns nil on success; non-nil on Redis-transport
	// failure. Caller is expected to log + swallow per the
	// best-effort contract.
	AddDevice(ctx context.Context, userID, deviceID string) error

	// RemoveDevice removes deviceID from userID's online set.
	// Idempotent: SREM on a non-member is a server-side no-op.
	// If deviceID was the last member, Redis auto-deletes the SET
	// key — no explicit cleanup needed. Returns nil on success;
	// non-nil on Redis-transport failure (caller swallows).
	RemoveDevice(ctx context.Context, userID, deviceID string) error

	// GetDevices returns the currently-online device IDs for
	// userID. Empty slice (NOT an error) when the user has no
	// devices online OR the key doesn't exist. Returns non-nil
	// error only on Redis-transport failure.
	//
	// No caller in this PR — included in the interface for the
	// future routing features that motivate this registry.
	GetDevices(ctx context.Context, userID string) ([]string, error)

	// IsOnline reports whether userID has at least one connected
	// device — i.e. the online-devices SET is non-empty. Backed by a
	// single SCARD (port.Cache.SetCardinality), so it only transfers
	// the member COUNT, never the members themselves: strictly cheaper
	// than GetDevices for the "is this user online at all?" question.
	//
	// A missing key reports 0 (offline) with no error, matching SCARD
	// semantics. Returns a non-nil error only on Redis-transport
	// failure; callers decide their own fail-open/closed policy.
	IsOnline(ctx context.Context, userID string) (bool, error)

	// CountDevices returns the number of currently-online devices for
	// userID — the cardinality of the online-devices SET. Backed by a
	// single SCARD (port.Cache.SetCardinality): it transfers only the
	// COUNT, never the member ids. Use it when the question is "how
	// many?" (e.g. multi-device sync gating) rather than "which?".
	//
	// Empty userID returns (0, nil) — defensive, mirroring GetDevices.
	// A missing key reports 0 with no error, matching SCARD semantics.
	// Returns a non-nil error only on Redis-transport failure; callers
	// decide their own fail-open/closed policy.
	CountDevices(ctx context.Context, userID string) (int64, error)
}

// Service is the canonical UserOnlineDevicesService backed by the
// project's Cache port. Stateless; safe for concurrent use.
type Service struct {
	cache port.Cache
}

// NewService wires the service from its single dependency.
func NewService(cache port.Cache) *Service {
	return &Service{cache: cache}
}

// AddDevice implements UserOnlineDevicesService.AddDevice.
//
// SADD + EXPIRE atomically (pipelined into one round-trip via
// port.Cache.SAddWithExpireBatch). The EXPIRE refreshes the SET's
// TTL to userOnlineDevicesTTL on every call — REGARDLESS of
// whether the SADD was a new add or a server-side no-op on an
// already-present deviceID. This is the refresh-on-IDENTIFY
// semantic: long-connected users stay in the set indefinitely as
// long as they keep IDENTIFY-ing within the TTL window.
//
// SAddWithExpireBatch is named "Batch" because it accepts a slice
// of (key, members) items + applies the SAME ttl to every key in
// one pipeline. Single-item use is fully supported; this is the
// single-key shape. If a future SADD-only (no TTL) primitive is
// preferred for SETs without lifecycle TTL, port.Cache.SAdd
// remains available — this service deliberately uses the
// TTL-pipelined variant for the refresh semantic.
//
// Empty userID/deviceID are a defensive no-op (returns nil without
// touching Redis). The IDENTIFY handler validates the session
// upstream; reaching here with empty values is a programming bug,
// not a runtime case worth a Redis round-trip or a failure log.
func (s *Service) AddDevice(ctx context.Context, userID, deviceID string) error {
	if userID == "" || deviceID == "" {
		return nil
	}
	key := keys.UserOnlineDevices(userID)
	if err := s.cache.SAddWithExpireBatch(ctx, []port.SAddItem{
		{Key: key, Members: []string{deviceID}},
	}, userOnlineDevicesTTL); err != nil {
		logger.Warn("user-online-devices: SADD+EXPIRE failed",
			"category", "ONLINE_DEVICES",
			"user_id", userID,
			"device_id", deviceID,
			"err", err)
		return err
	}
	logger.Debug("user-online-devices: device added (TTL refreshed)",
		"category", "ONLINE_DEVICES",
		"user_id", userID,
		"device_id", deviceID,
		"ttl", userOnlineDevicesTTL.String())
	return nil
}

// RemoveDevice implements UserOnlineDevicesService.RemoveDevice.
//
// Empty userID/deviceID — defensive no-op. The disconnect handler
// gates on an authenticated session upstream; empty values here
// would be a programming bug.
//
// Empty-set cleanup is Redis-native: SREM of the last member
// auto-deletes the SET key (standard Redis behavior for empty
// data-structure keys). No client-side SCARD + DEL needed.
func (s *Service) RemoveDevice(ctx context.Context, userID, deviceID string) error {
	if userID == "" || deviceID == "" {
		return nil
	}
	key := keys.UserOnlineDevices(userID)
	if err := s.cache.SRem(ctx, key, deviceID); err != nil {
		logger.Warn("user-online-devices: SREM failed",
			"category", "ONLINE_DEVICES",
			"user_id", userID,
			"device_id", deviceID,
			"err", err)
		return err
	}
	logger.Debug("user-online-devices: device removed",
		"category", "ONLINE_DEVICES",
		"user_id", userID,
		"device_id", deviceID)
	return nil
}

// GetDevices implements UserOnlineDevicesService.GetDevices.
//
// Empty userID returns (nil, nil) — defensive. The port.Cache
// SMembers contract returns a non-nil empty slice for a missing
// key, which we pass through verbatim (callers can distinguish
// "no devices online" from "error" via err == nil).
func (s *Service) GetDevices(ctx context.Context, userID string) ([]string, error) {
	if userID == "" {
		return nil, nil
	}
	key := keys.UserOnlineDevices(userID)
	members, err := s.cache.SMembers(ctx, key)
	if err != nil {
		logger.Warn("user-online-devices: SMEMBERS failed",
			"category", "ONLINE_DEVICES",
			"user_id", userID,
			"err", err)
		return nil, err
	}
	return members, nil
}

// IsOnline implements UserOnlineDevicesService.IsOnline.
//
// Delegates to CountDevices and reports cardinality > 0 — "online" is
// just "has at least one connected device". Keeping the SCARD read in
// one place (CountDevices) avoids two copies of the same cache call.
func (s *Service) IsOnline(ctx context.Context, userID string) (bool, error) {
	count, err := s.CountDevices(ctx, userID)
	if err != nil {
		return false, err
	}
	return count > 0, nil
}

// CountDevices implements UserOnlineDevicesService.CountDevices.
//
// Empty userID returns (0, nil) — defensive, mirroring GetDevices.
// Otherwise a single SCARD. SetCardinality returns 0 (not an error)
// for a missing key, so an absent SET reads as zero connected devices
// without a separate exists-check round-trip.
func (s *Service) CountDevices(ctx context.Context, userID string) (int64, error) {
	if userID == "" {
		return 0, nil
	}
	key := keys.UserOnlineDevices(userID)
	count, err := s.cache.SetCardinality(ctx, key)
	if err != nil {
		logger.Warn("user-online-devices: SCARD failed",
			"category", "ONLINE_DEVICES",
			"user_id", userID,
			"err", err)
		return 0, err
	}
	return count, nil
}

// Compile-time assertion that Service satisfies the interface.
var _ UserOnlineDevicesService = (*Service)(nil)
