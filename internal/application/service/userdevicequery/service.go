// Package userdevicequery is the reusable application-side abstraction
// for reading a user's registered devices from the per-user device
// HASH cache (key user:{userID}:devices, written by the signal-keys-
// service). Future socket events that need device IDs inject this
// service rather than re-implementing the EXISTS → HGETALL → exclude
// orchestration.
//
// Three methods:
//
//   - GetUserDeviceIDs(userID)              → all device IDs (best-
//                                              effort: hydrates on miss
//                                              via gRPC; transient
//                                              failures collapse to []).
//   - GetOtherUserDeviceIDs(userID, devID)  → all except devID. Direct
//                                              equality match (device
//                                              IDs are opaque + case-
//                                              sensitive).
//   - EnsureUserDevicesCached(userID)       → fire-and-forget hydration.
//                                              Sibling of the legacy
//                                              userdevicebootstrap path
//                                              (which this service
//                                              REPLACES; the IDENTIFY
//                                              handler invokes
//                                              EnsureUserDevicesCached
//                                              at Step 7.5).
//
// Failure policy (per TS spec):
//   - Cache miss: re-check EXISTS after gRPC; if still empty (user
//     has zero devices, or gRPC reported cached=false), return [].
//   - gRPC error: log warn, return []. NEVER throw.
//   - Redis transport error: propagate (the handler emits
//     INTERNAL_SERVER_ERROR via WithErrorRecovery). Distinct from
//     "no devices cached" — infrastructure is broken.
//
// CACHE-DATA-TYPE NOTE (HASH-vs-SET coordination):
//   The signal-keys-service has historically written this key as a
//   Redis SET (SADD key id1 id2 ...). The current cross-service
//   spec calls for a HASH (HSET key id1 metadataJSON ...). Until
//   the server side is migrated, HGetAll on the existing SET would
//   return a WRONGTYPE Redis error. To avoid masking that failure
//   as INTERNAL_SERVER_ERROR while still keeping the event best-
//   effort during the coordinated rollout, WRONGTYPE responses
//   here log warn + return []. Once the server side is on HASH the
//   warning stops firing and that branch is dead code (kept as
//   defence-in-depth; remove in a follow-up after a clean week of
//   metrics).
package userdevicequery

import (
	"context"
	"strings"

	"socket-gateway-service/internal/application/cache/keys"
	"socket-gateway-service/internal/application/port"
	"socket-gateway-service/pkg/logger"
)

// UserDeviceQueryService is the application-side abstraction for
// reading a user's registered devices from the per-user HASH cache.
// Handlers inject the interface (testable, swappable) rather than
// the concrete Service.
type UserDeviceQueryService interface {
	// GetUserDeviceIDs returns every device ID registered for userID.
	// On cache miss, triggers gRPC hydration and re-checks; on any
	// best-effort failure mode (gRPC down, user has zero devices)
	// resolves to []. Redis-transport failures DO propagate — the
	// caller emits INTERNAL_SERVER_ERROR.
	GetUserDeviceIDs(ctx context.Context, userID string) ([]string, error)

	// GetOtherUserDeviceIDs returns every device ID registered for
	// userID EXCEPT excludedDeviceID. Convenience wrapper over
	// GetUserDeviceIDs for handlers that fan out to the user's
	// COMPANION devices (e.g. GET_MY_DEVICES). Exclusion is direct
	// string equality — device IDs are opaque and case-sensitive.
	GetOtherUserDeviceIDs(ctx context.Context, userID, excludedDeviceID string) ([]string, error)

	// EnsureUserDevicesCached triggers gRPC hydration of the device
	// cache if it's missing. Fire-and-forget — submits one task to
	// the AsyncRunner and returns immediately. Used by the IDENTIFY
	// post-ACK flow (sibling of the Kafka-based usercachebootstrap).
	// Empty userID is a defensive no-op.
	EnsureUserDevicesCached(ctx context.Context, userID string)
}

// Service is the concrete UserDeviceQueryService backed by the
// existing project primitives (Cache port, UserDeviceCacheClient
// port, AsyncRunner port, key builder). Stateless; safe for
// concurrent use.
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

// GetUserDeviceIDs runs the three-step cache-miss flow:
//
//  1. EXISTS — on hit, HGetAll + return the field-name list.
//  2. On miss, gRPC CacheUserDevices to ask the signal-keys-service
//     to populate the HASH from its source of truth.
//  3. Re-check EXISTS — handles the zero-device-user case (gRPC
//     resolves cached=false and never writes the key) and the
//     race where a concurrent eviction wins. On still-empty,
//     return [] (best-effort, not an error).
//
// gRPC errors are caught and collapsed to [] (logged warn). Redis
// EXISTS errors propagate — that's a real infrastructure failure
// and the handler should emit INTERNAL_SERVER_ERROR.
//
// HGetAll on a key whose underlying type is SET (legacy server-side
// shape) yields a WRONGTYPE Redis error: the WRONGTYPE branch logs
// warn + returns [] to stay best-effort during the cross-service
// HASH migration. See package doc.
func (s *Service) GetUserDeviceIDs(ctx context.Context, userID string) ([]string, error) {
	if userID == "" {
		return nil, nil
	}

	key := keys.UserDevices(userID)

	exists, err := s.cache.Exists(ctx, key)
	if err != nil {
		// Redis transport failure — propagate so the handler can
		// emit INTERNAL_SERVER_ERROR.
		return nil, err
	}

	if exists {
		ids, err := s.fetchDeviceIDs(ctx, key, userID)
		if err != nil {
			return nil, err
		}
		logger.Info("user-device query: cache hit",
			"user_id", userID, "device_count", len(ids))
		return ids, nil
	}

	// Cache miss — trigger hydration via the resilient gRPC client.
	logger.Info("user-device query: cache miss; triggering hydration",
		"user_id", userID, "key", key)

	cached, grpcErr := s.deviceCache.CacheUserDevices(ctx, userID)
	if grpcErr != nil {
		// gRPC failure (after the resilient client exhausted its
		// retry budget). Log + swallow: the next call retries
		// naturally because the key remains absent.
		logger.Warn("user-device query: gRPC hydration failed; returning empty",
			"user_id", userID, "err", grpcErr)
		return []string{}, nil
	}
	logger.Info("user-device query: gRPC hydration completed",
		"user_id", userID, "cached", cached)

	// Re-check after hydration. cached=false means the server had
	// no devices to write — the key is still absent. cached=true
	// means the server wrote the HASH — we should now hit on
	// EXISTS, but a racy eviction is possible.
	existsAfter, err := s.cache.Exists(ctx, key)
	if err != nil {
		return nil, err
	}
	if !existsAfter {
		logger.Info("user-device query: cache still empty after hydration; returning empty",
			"user_id", userID)
		return []string{}, nil
	}

	ids, err := s.fetchDeviceIDs(ctx, key, userID)
	if err != nil {
		return nil, err
	}
	logger.Info("user-device query: device list fetched after hydration",
		"user_id", userID, "device_count", len(ids))
	return ids, nil
}

// GetOtherUserDeviceIDs delegates to GetUserDeviceIDs and filters
// out excludedDeviceID via case-sensitive direct equality. Device IDs
// are opaque strings — no lowercasing, no normalisation.
//
// Empty excludedDeviceID returns the full list unchanged (callers
// that intend to fetch every device pass "" rather than calling
// GetUserDeviceIDs directly — preserves symmetry at the call site).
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

// EnsureUserDevicesCached submits one async task that EXISTS-checks
// and (on miss) triggers gRPC hydration. Never throws — used by the
// IDENTIFY post-ACK flow where any failure must NOT affect
// IDENTIFY_ACK delivery.
//
// userID is captured by value; the cache / deviceCache references
// on s are stable for the process lifetime, so closing over the
// receiver is safe. The closure receives a fresh background-derived
// taskCtx from the runner with its per-task budget — ctx (this
// scope) would die when the handler returns and would cancel the
// gRPC call.
func (s *Service) EnsureUserDevicesCached(_ context.Context, userID string) {
	if userID == "" {
		return
	}
	s.async.Run(func(taskCtx context.Context) {
		s.ensure(taskCtx, userID)
	})
}

// ensure is the body of EnsureUserDevicesCached's async task.
// Best-effort by design — every failure mode logs and returns; the
// next IDENTIFY retries naturally because the Redis key remains
// absent.
func (s *Service) ensure(ctx context.Context, userID string) {
	key := keys.UserDevices(userID)
	exists, err := s.cache.Exists(ctx, key)
	if err != nil {
		logger.Warn("user-device query: ensure — EXISTS failed",
			"user_id", userID, "key", key, "err", err)
		return
	}
	if exists {
		logger.Info("user-device query: ensure — cache hit; no hydration needed",
			"user_id", userID, "key", key)
		return
	}
	logger.Info("user-device query: ensure — cache miss; triggering hydration",
		"user_id", userID, "key", key)
	cached, err := s.deviceCache.CacheUserDevices(ctx, userID)
	if err != nil {
		logger.Warn("user-device query: ensure — gRPC hydration failed",
			"user_id", userID, "err", err)
		return
	}
	logger.Info("user-device query: ensure — gRPC hydration succeeded",
		"user_id", userID, "cached", cached)
}

// fetchDeviceIDs HGetAll's the HASH and returns just the field
// names. Values (device-metadata JSON) are intentionally discarded
// here — this service is IDs-only; a future
// GetUserDevicesWithMetadata method would consume the values.
//
// WRONGTYPE handling: if the key was written as a Redis SET by the
// legacy server-side path (pre-HASH-migration), HGetAll returns
// a Redis WRONGTYPE error. Collapse to [] + warn rather than
// propagate — the event stays best-effort during the cross-service
// rollout. Detected by substring match because go-redis returns the
// raw server error string; a typed sentinel would require
// infrastructure coupling we don't want in the application layer.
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
