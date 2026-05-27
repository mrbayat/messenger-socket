// Package userdevicebootstrap hydrates the per-user device-set
// Redis cache (user:{userID}:devices) at IDENTIFY time. On
// Bootstrap, the service checks the key's presence; on cache miss
// it triggers an asynchronous gRPC call to the signal-keys-service
// (UserDeviceCacheClient.CacheUserDevices) which populates the
// cache from its source of truth.
//
// Lifetime + decoupling:
//
//	[WS goroutine]  IDENTIFY_ACK emit → Bootstrap(ctx, userId) → return
//	[pool worker]   EXISTS → gRPC CacheUserDevices on miss
//
// Bootstrap is fire-and-forget: it submits one task to the bounded
// AsyncRunner and returns immediately. IDENTIFY_ACK latency is
// unchanged. The closure captures userID by value; the cache /
// gRPC client / runner are read inside the goroutine using
// taskCtx (background-derived, runner-bounded timeout).
//
// SIBLING of usercachebootstrap: that service hydrates Kafka-based
// caches by PUBLISHING populate-requests; this service hydrates
// the gRPC-based device cache by calling the server RPC directly.
// Different dispatch mechanism, identical fire-and-forget +
// log-and-swallow discipline.
//
// Failure policy: every failure path is log + continue.
//   - Redis EXISTS error → log WARN, return; cache state is
//     unknown, but skipping the gRPC call is the safe choice (the
//     next IDENTIFY retries naturally).
//   - gRPC error → log WARN, return; the resilient gRPC client's
//     retry policy (UNAVAILABLE / DEADLINE_EXCEEDED) has already
//     run; further retry here would be redundant.
//   - Empty userID → defensive no-op.
//
// NONE of these failures disconnect the socket, fail IDENTIFY, or
// propagate back to the IDENTIFY handler. The bootstrap is a
// best-effort cache optimization, not auth-critical.
//
// Extensibility: if a SECOND gRPC-based cache hydration is added
// later, prefer adding a sibling service over parameterizing this
// one. The spec is explicit: one focused service per hydration
// concern; no orchestrator.
package userdevicebootstrap

import (
	"context"

	"socket-gateway-service/internal/application/cache/keys"
	"socket-gateway-service/internal/application/port"
	"socket-gateway-service/pkg/logger"
)

// UserDeviceBootstrapService is the application-side abstraction
// for the IDENTIFY user-device cache hydration. The IDENTIFY
// handler depends on this interface, not on the concrete struct,
// so future variations (no-op for tests, policy-gated wrapper,
// etc.) plug in without touching the handler.
type UserDeviceBootstrapService interface {
	// Bootstrap kicks off async user-device cache hydration for
	// userID. Returns nothing: failure modes are server-internal
	// and recovered by the next IDENTIFY. Non-blocking — the
	// WebSocket goroutine returns before any Redis or gRPC work
	// runs.
	Bootstrap(ctx context.Context, userID string)
}

// Service is the concrete UserDeviceBootstrapService backed by
// the existing project primitives (Cache port, UserDeviceCacheClient
// port, AsyncRunner port, key builder). Stateless; safe for
// concurrent use.
type Service struct {
	cache       port.Cache
	deviceCache port.UserDeviceCacheClient
	async       port.AsyncRunner
}

// NewService wires the bootstrap from its three ports. No timeout
// parameter: the AsyncRunner injects a fresh background-derived
// taskCtx with the runner's configured per-task budget; the gRPC
// client applies its per-call default deadline inside that.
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

// Bootstrap submits one task to the AsyncRunner that runs the
// EXISTS check + gRPC populate sequentially. userID is captured
// by value into the closure; cache / deviceCache references on s
// are stable for the process lifetime, so closing over the
// receiver is safe.
//
// Empty userID is a defensive no-op — IDENTIFY guarantees a real
// userID by the time it reaches here, but a future caller that
// skips the guarantee shouldn't be able to inject an empty-key
// EXISTS call into Redis or an empty userID into the gRPC server.
func (s *Service) Bootstrap(_ context.Context, userID string) {
	if userID == "" {
		// TODO(observability): increment a
		// "user_device_bootstrap_empty_userid" counter. Shouldn't fire.
		return
	}

	s.async.Run(func(taskCtx context.Context) {
		s.hydrate(taskCtx, userID)
	})
}

// hydrate runs the EXISTS check + gRPC populate on miss. Best-
// effort by design — every failure mode logs and returns; the
// next IDENTIFY retries naturally because the Redis key remains
// absent. Errors are NEVER propagated to the caller (the
// runner-submitted closure has no return), so a Redis or gRPC
// blip cannot affect anything outside this method.
func (s *Service) hydrate(ctx context.Context, userID string) {
	key := keys.UserDevices(userID)
	exists, err := s.cache.Exists(ctx, key)
	if err != nil {
		// Redis transport failure: cache state is unknown. Skip
		// the populate (possibly redundant, possibly wrong) and
		// move on. The next IDENTIFY retries.
		// TODO(observability): metric label outcome="redis_error".
		logger.Warn("user-device bootstrap: EXISTS failed",
			"user_id", userID, "key", key, "err", err)
		return
	}
	if exists {
		// Cache present — signal-keys-service already populated
		// it. Nothing to do.
		// TODO(observability): metric label outcome="hit".
		logger.Info("user-device bootstrap: cache hit",
			"user_id", userID, "key", key)
		return
	}

	// Cache MISSING — trigger hydration via the resilient gRPC
	// client. The client's interceptor chain handles x-api-key
	// auth, retry on UNAVAILABLE / DEADLINE_EXCEEDED, and per-call
	// default deadline; this method does not re-implement any of
	// those.
	logger.Info("user-device bootstrap: cache miss; triggering hydration",
		"user_id", userID, "key", key)

	cached, err := s.deviceCache.CacheUserDevices(ctx, userID)
	if err != nil {
		// gRPC failure (after the resilient client exhausted its
		// retry budget). Log + swallow; the next IDENTIFY retries.
		// TODO(observability): metric label outcome="grpc_error".
		logger.Warn("user-device bootstrap: gRPC hydration failed",
			"user_id", userID, "err", err)
		return
	}

	// TODO(observability): metric label outcome="miss_hydrated"
	// (split on `cached` for zero-device-user vs populated).
	logger.Info("user-device bootstrap: gRPC hydration succeeded",
		"user_id", userID, "cached", cached)
}

// Compile-time assertion that Service satisfies the interface.
var _ UserDeviceBootstrapService = (*Service)(nil)
