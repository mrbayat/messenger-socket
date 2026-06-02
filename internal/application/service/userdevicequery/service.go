// Package userdevicequery is the reusable application-side abstraction
// for reading a user's registered devices from the per-user device
// HASH cache (key user:{userID}:devices, written by the signal-keys-
// service). Five methods, three callers today:
//
//   - GetUserDeviceIDs(userID)             → device IDs only (cheap;
//                                              consumed by GET_MY_DEVICES
//                                              + IDENTIFY).
//   - GetOtherUserDeviceIDs(userID, devID) → IDs minus excluded.
//   - GetUserDevices(userID)               → full UserDeviceInfo
//                                              objects (HGETALL + parse;
//                                              consumed by the admin-
//                                              only GET_MY_FULL_DEVICES).
//   - GetOtherUserDevices(userID, devID)   → full objects minus excluded.
//   - EnsureUserDevicesCached(userID)      → fire-and-forget bootstrap
//                                              (the IDENTIFY pre-warm uses
//                                              the synchronous Get* path
//                                              now, but the method is kept
//                                              for callers that only need
//                                              hydration without a read).
//
// SHARED BOOTSTRAP: every read path runs the same EXISTS → on-miss
// gRPC-hydrate → re-EXISTS sequence via ensureCachePopulated. That
// is the ONE place EXISTS+gRPC live; the per-method final read
// (iterate keys vs parse values) is the only divergence. No
// duplication across methods, by design.
//
// HKEYS-vs-HGETALL note (Go-project specific): port.Cache does not
// expose HKeys; the documented idiom across the project is "HGetAll
// + discard values cheaply" (see cache_port.go HGetAll doc, and
// usergroups.hashKeysToSet). Both GetUserDeviceIDs and GetUserDevices
// therefore call HGetAll under the hood — the IDs path iterates the
// map's keys (no JSON-parse cost), the full-objects path parses each
// value. No regression for the existing IDs-only consumers.
//
// Failure policy (every method, including the bootstrap):
//   - Redis EXISTS/HGETALL transport error → propagate. Handlers
//     emit INTERNAL_SERVER_ERROR.
//   - gRPC hydration error → log warn, treat as "cache still empty",
//     return []. NEVER throw.
//   - HGETALL on a SET-shaped key (WRONGTYPE — coexists with the
//     legacy server-side population during the HASH migration) → log
//     warn, return []. NEVER throw.
//   - Per-entry JSON unmarshal error in GetUserDevices → log warn,
//     skip the bad entry, keep the rest. NEVER throw for one corrupt
//     metadata blob.
//
// CACHE-DATA-TYPE NOTE (HASH-vs-SET coordination): see
// keys.UserDevices for the cross-service rollout context. This
// service codes against HASH; WRONGTYPE → empty handles the
// pre-migration state gracefully.
package userdevicequery

import (
	"context"
	"encoding/json"
	"strings"

	"socket-gateway-service/internal/application/cache/keys"
	"socket-gateway-service/internal/application/port"
	"socket-gateway-service/internal/domain/userdevice"
	"socket-gateway-service/pkg/logger"
)

// UserDeviceQueryService is the application-side abstraction for
// reading a user's registered devices. Handlers inject the interface
// (testable, swappable) rather than the concrete Service.
type UserDeviceQueryService interface {
	// GetUserDeviceIDs returns every device ID registered for userID.
	// On cache miss, triggers gRPC hydration and re-checks; on any
	// best-effort failure mode (gRPC down, user has zero devices)
	// resolves to []. Redis-transport failures DO propagate — the
	// caller emits INTERNAL_SERVER_ERROR.
	GetUserDeviceIDs(ctx context.Context, userID string) ([]string, error)

	// GetOtherUserDeviceIDs returns every device ID registered for
	// userID EXCEPT excludedDeviceID. Convenience wrapper over
	// GetUserDeviceIDs. Exclusion is direct case-sensitive equality.
	GetOtherUserDeviceIDs(ctx context.Context, userID, excludedDeviceID string) ([]string, error)

	// GetUserDevices returns every device's full metadata for userID
	// (HGETALL + parse). Same bootstrap as GetUserDeviceIDs; only the
	// final read shape differs. Exclusion-agnostic — callers that
	// need to drop a specific device use GetOtherUserDevices.
	//
	// Corrupt JSON in a single HASH value is skipped (logged warn)
	// rather than failing the whole fetch.
	GetUserDevices(ctx context.Context, userID string) ([]userdevice.UserDeviceInfo, error)

	// GetOtherUserDevices returns every device's full metadata for
	// userID EXCEPT excludedDeviceID. Full-object analog of
	// GetOtherUserDeviceIDs.
	GetOtherUserDevices(ctx context.Context, userID, excludedDeviceID string) ([]userdevice.UserDeviceInfo, error)

	// EnsureUserDevicesCached triggers gRPC hydration of the device
	// cache if it's missing. Fire-and-forget — submits one task to
	// the AsyncRunner and returns immediately. Never rejects.
	EnsureUserDevicesCached(ctx context.Context, userID string)
}

// Service is the concrete UserDeviceQueryService. Stateless; safe
// for concurrent use.
type Service struct {
	cache       port.Cache
	deviceCache port.UserDeviceCacheClient
	async       port.AsyncRunner
}

// NewService wires the service from its three ports.
func NewService(
	cache port.Cache,
	deviceCache port.UserDeviceCacheClient,
	async port.AsyncRunner,
) *Service {
	return &Service{
		cache:       cache,
		deviceCache: deviceCache,
		async:       async,
	}
}

// ensureCachePopulated runs the SHARED bootstrap sub-flow:
//
//  1. EXISTS — on hit, return (true, nil) immediately.
//  2. On miss, call the resilient UserDeviceCacheClient to ask the
//     signal-keys-service to populate the HASH from its source of
//     truth.
//  3. Re-check EXISTS — handles cached=false (zero-device user;
//     server never writes the key) and the rare eviction race.
//
// Returns:
//   - (true, nil)  — key is populated and ready for the caller's
//                    final read (HGETALL).
//   - (false, nil) — best-effort hydration finished but the key is
//                    still absent. Callers should return [].
//   - (_, err)     — Redis-transport failure. Callers propagate so
//                    the handler emits INTERNAL_SERVER_ERROR.
//
// gRPC errors are caught HERE (log warn, return false, nil) — the
// resilient client's retry budget has already been spent; further
// retry up the stack would be redundant.
func (s *Service) ensureCachePopulated(ctx context.Context, userID, key string) (bool, error) {
	exists, err := s.cache.Exists(ctx, key)
	if err != nil {
		return false, err
	}
	if exists {
		logger.Info("user-device query: cache hit",
			"user_id", userID, "key", key)
		return true, nil
	}

	logger.Info("user-device query: cache miss; triggering hydration",
		"user_id", userID, "key", key)

	cached, grpcErr := s.deviceCache.CacheUserDevices(ctx, userID)
	if grpcErr != nil {
		logger.Warn("user-device query: gRPC hydration failed",
			"user_id", userID, "err", grpcErr)
		return false, nil
	}
	logger.Info("user-device query: gRPC hydration completed",
		"user_id", userID, "cached", cached)

	existsAfter, err := s.cache.Exists(ctx, key)
	if err != nil {
		return false, err
	}
	if !existsAfter {
		logger.Info("user-device query: cache still empty after hydration",
			"user_id", userID)
		return false, nil
	}
	return true, nil
}

// GetUserDeviceIDs returns the user's device IDs. Cheap path: after
// the shared bootstrap, HGetAll's keys are taken without parsing
// values. The Go-project port.Cache does not expose HKEYS; HGetAll
// with map-key iteration is the established equivalent (see
// usergroups.hashKeysToSet for the same idiom).
//
// Contract preservation note: this method is the read used by
// GET_MY_DEVICES (via GetOtherUserDeviceIDs) and the IDENTIFY
// pre-ACK fetch. The refactor changes only the internal structure
// (extracted bootstrap); the signature, return shape, and failure
// modes are unchanged.
func (s *Service) GetUserDeviceIDs(ctx context.Context, userID string) ([]string, error) {
	if userID == "" {
		return nil, nil
	}
	key := keys.UserDevices(userID)

	populated, err := s.ensureCachePopulated(ctx, userID, key)
	if err != nil {
		return nil, err
	}
	if !populated {
		return []string{}, nil
	}

	ids, err := s.fetchDeviceIDs(ctx, key, userID)
	if err != nil {
		return nil, err
	}
	logger.Info("user-device query: device IDs fetched",
		"user_id", userID, "device_count", len(ids))
	return ids, nil
}

// GetOtherUserDeviceIDs is a thin filter over GetUserDeviceIDs.
// Empty excludedDeviceID returns the full list unchanged.
func (s *Service) GetOtherUserDeviceIDs(ctx context.Context, userID, excludedDeviceID string) ([]string, error) {
	all, err := s.GetUserDeviceIDs(ctx, userID)
	if err != nil {
		return nil, err
	}
	if excludedDeviceID == "" || len(all) == 0 {
		return all, nil
	}
	out := make([]string, 0, len(all))
	for _, id := range all {
		if id != excludedDeviceID {
			out = append(out, id)
		}
	}
	return out, nil
}

// GetUserDevices returns the full metadata for every registered
// device. Same shared bootstrap as GetUserDeviceIDs; the divergence
// is the final read — HGetAll's values are JSON-parsed and merged
// with the HASH field name (the deviceId) into UserDeviceInfo.
//
// Exclusion-agnostic by design: callers that need to drop the
// current device use GetOtherUserDevices. Keeping the core method
// exclusion-free is what lets the same service back both
// GET_MY_FULL_DEVICES (excludes self) and any future event that
// needs the full list.
//
// Corrupt JSON for a single device is skipped (warn-logged) so one
// bad entry cannot break the whole fetch — relevant if a future
// producer change ships a partial schema migration.
func (s *Service) GetUserDevices(ctx context.Context, userID string) ([]userdevice.UserDeviceInfo, error) {
	if userID == "" {
		return nil, nil
	}
	key := keys.UserDevices(userID)

	populated, err := s.ensureCachePopulated(ctx, userID, key)
	if err != nil {
		return nil, err
	}
	if !populated {
		return []userdevice.UserDeviceInfo{}, nil
	}

	devices, err := s.fetchDevices(ctx, key, userID)
	if err != nil {
		return nil, err
	}
	logger.Info("user-device query: full devices fetched",
		"user_id", userID, "device_count", len(devices))
	return devices, nil
}

// GetOtherUserDevices is the full-object analog of
// GetOtherUserDeviceIDs.
func (s *Service) GetOtherUserDevices(ctx context.Context, userID, excludedDeviceID string) ([]userdevice.UserDeviceInfo, error) {
	all, err := s.GetUserDevices(ctx, userID)
	if err != nil {
		return nil, err
	}
	if excludedDeviceID == "" || len(all) == 0 {
		return all, nil
	}
	out := make([]userdevice.UserDeviceInfo, 0, len(all))
	for _, d := range all {
		if d.DeviceID != excludedDeviceID {
			out = append(out, d)
		}
	}
	return out, nil
}

// EnsureUserDevicesCached submits one async task that runs the
// shared bootstrap. Used by callers that want hydration but do
// not read the result (the IDENTIFY pre-warm migrated to the
// synchronous Get* path; this remains for any future caller).
func (s *Service) EnsureUserDevicesCached(_ context.Context, userID string) {
	if userID == "" {
		return
	}
	s.async.Run(func(taskCtx context.Context) {
		key := keys.UserDevices(userID)
		if _, err := s.ensureCachePopulated(taskCtx, userID, key); err != nil {
			logger.Warn("user-device query: ensure — Redis failure",
				"user_id", userID, "err", err)
		}
	})
}

// fetchDeviceIDs HGetAll's the HASH and returns just the field
// names (no JSON parse cost — the values are discarded by skipping
// them in the iteration).
//
// WRONGTYPE handling: HGetAll on a SET (legacy server-side shape)
// returns a Redis WRONGTYPE error. Collapse to [] + warn rather
// than propagate; the event stays best-effort during the cross-
// service HASH migration. See keys.UserDevices doc.
func (s *Service) fetchDeviceIDs(ctx context.Context, key, userID string) ([]string, error) {
	pairs, err := s.cache.HGetAll(ctx, key)
	if err != nil {
		if isWrongTypeErr(err) {
			logger.Warn("user-device query: HGETALL returned WRONGTYPE; legacy SET-shaped cache, returning empty",
				"user_id", userID, "key", key, "err", err)
			return []string{}, nil
		}
		return nil, err
	}
	if len(pairs) == 0 {
		return []string{}, nil
	}
	ids := make([]string, 0, len(pairs))
	for id := range pairs {
		ids = append(ids, id)
	}
	return ids, nil
}

// fetchDevices HGetAll's the HASH and parses each value into a
// UserDeviceInfo, merging the HASH field name as DeviceID.
//
// Per-entry JSON parse failures are SKIPPED + warn-logged — a single
// corrupt blob does NOT fail the whole fetch. WRONGTYPE handling
// mirrors fetchDeviceIDs.
func (s *Service) fetchDevices(ctx context.Context, key, userID string) ([]userdevice.UserDeviceInfo, error) {
	pairs, err := s.cache.HGetAll(ctx, key)
	if err != nil {
		if isWrongTypeErr(err) {
			logger.Warn("user-device query: HGETALL returned WRONGTYPE; legacy SET-shaped cache, returning empty",
				"user_id", userID, "key", key, "err", err)
			return []userdevice.UserDeviceInfo{}, nil
		}
		return nil, err
	}
	if len(pairs) == 0 {
		return []userdevice.UserDeviceInfo{}, nil
	}
	devices := make([]userdevice.UserDeviceInfo, 0, len(pairs))
	for deviceID, raw := range pairs {
		// Parse into a deviceID-less staging struct so a malformed
		// `deviceId` field inside the stored JSON cannot override
		// the authoritative HASH field name. The HASH field IS the
		// canonical deviceId; the stored JSON is metadata only.
		//
		// `deviceType` is intentionally NOT in this staging struct
		// (matching the trimmed wire contract on UserDeviceInfo).
		// If a future field is added back, mirror the spelling in
		// BOTH places — here and on UserDeviceInfo — and verify the
		// producer writes it into the HASH value.
		var meta struct {
			Platform         string `json:"platform"`
			OS               string `json:"os"`
			OSVersion        string `json:"osVersion"`
			ScreenResolution string `json:"screenResolution"`
			AppVersion       string `json:"appVersion"`
		}
		if err := json.Unmarshal([]byte(raw), &meta); err != nil {
			logger.Warn("user-device query: corrupt device metadata; skipping entry",
				"user_id", userID, "device_id", deviceID, "err", err)
			continue
		}
		devices = append(devices, userdevice.UserDeviceInfo{
			DeviceID:         deviceID,
			Platform:         meta.Platform,
			OS:               meta.OS,
			OSVersion:        meta.OSVersion,
			ScreenResolution: meta.ScreenResolution,
			AppVersion:       meta.AppVersion,
		})
	}
	return devices, nil
}

// isWrongTypeErr detects Redis WRONGTYPE errors via substring
// match. Both go-redis and the underlying RESP error message
// always start with "WRONGTYPE Operation against a key holding the
// wrong kind of value" — no typed sentinel in the driver to test
// against from the application layer.
func isWrongTypeErr(err error) bool {
	return err != nil && strings.Contains(err.Error(), "WRONGTYPE")
}

// Compile-time assertion that Service satisfies the interface.
var _ UserDeviceQueryService = (*Service)(nil)
