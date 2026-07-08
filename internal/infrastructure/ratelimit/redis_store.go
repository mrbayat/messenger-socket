// Package ratelimit (infrastructure ring) implements the per-event rate
// limiter's outer machinery: the authoritative L2 Redis token-bucket
// store, the per-instance L1 lease cache, and the TieredRateLimiter that
// composes them behind the domain RateLimiter port.
//
// Store choice: a DEDICATED go-redis/v9 client, constructed from the same
// RedisConfig the Socket.IO broadcast adapter already uses (see
// internal/infrastructure/socketio/adapter). Reusing the cluster with a
// dedicated client + the "rl:" key namespace isolates limiter load from
// both the v7 cache adapter and the v9 broadcast adapter while sharing
// the infrastructure. redis.NewScript gives EVALSHA with automatic
// NOSCRIPT→EVAL fallback for free.
package ratelimit

import (
	"context"
	_ "embed"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"

	domain "socket-gateway-service/internal/domain/ratelimit"
	"socket-gateway-service/internal/infrastructure/config"
)

// tokenBucketLua is the atomic batch-lease script (see token_bucket.lua).
// Embedded at build time so there is no runtime file dependency.
//
//go:embed token_bucket.lua
var tokenBucketLua string

// tokenBucketScript is loaded once. Run() sends EVALSHA and transparently
// falls back to EVAL on NOSCRIPT (e.g. after a Redis restart / failover),
// re-caching the script — no manual SCRIPT LOAD bookkeeping needed.
var tokenBucketScript = redis.NewScript(tokenBucketLua)

// RedisTokenBucketStore is the L2 authoritative store implementing the
// domain TokenBucketStore port. Stateless beyond its client + tuning;
// safe for concurrent use.
type RedisTokenBucketStore struct {
	client    redis.Scripter
	closer    func() error
	keyTTL    time.Duration // idle PEXPIRE applied to each bucket key
	l2Timeout time.Duration // hard per-call deadline (never block the socket goroutine)
}

// NewRedisTokenBucketStore builds the dedicated v9 client from
// RedisConfig (mirroring the broadcast adapter's construction), verifies
// reachability with a PING, and returns the store plus a cleanup that
// closes the client. keyTTL is the idle expiry stamped on each bucket
// key; l2Timeout bounds every lease call.
func NewRedisTokenBucketStore(
	ctx context.Context,
	redisCfg config.RedisConfig,
	keyTTL, l2Timeout time.Duration,
) (*RedisTokenBucketStore, func(), error) {
	client := redis.NewClient(&redis.Options{
		Addr:         redisCfg.Addr,
		Password:     redisCfg.Password,
		DB:           redisCfg.DB,
		PoolSize:     redisCfg.PoolSize,
		MinIdleConns: redisCfg.MinIdleConns,
	})
	if err := client.Ping(ctx).Err(); err != nil {
		_ = client.Close()
		return nil, nil, fmt.Errorf("ratelimit store: ping: %w", err)
	}
	s := &RedisTokenBucketStore{
		client:    client,
		closer:    client.Close,
		keyTTL:    keyTTL,
		l2Timeout: l2Timeout,
	}
	return s, func() { _ = s.Close() }, nil
}

// newStoreWithScripter is the test/seam constructor: inject any
// redis.Scripter (e.g. a client pointed at miniredis or a live Redis in
// an integration test) without the PING/lifecycle plumbing.
func newStoreWithScripter(c redis.Scripter, keyTTL, l2Timeout time.Duration) *RedisTokenBucketStore {
	return &RedisTokenBucketStore{client: c, keyTTL: keyTTL, l2Timeout: l2Timeout}
}

// Lease implements domain.TokenBucketStore. One atomic round-trip: the
// Lua script refills the bucket using the server clock and hands back up
// to `batch` whole tokens. A store error (unreachable / timeout) is
// returned to the caller, which fails open.
func (s *RedisTokenBucketStore) Lease(
	ctx context.Context,
	key string,
	rule domain.Rule,
	batch int,
) (domain.LeaseResult, error) {
	if s.l2Timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, s.l2Timeout)
		defer cancel()
	}

	res, err := tokenBucketScript.Run(
		ctx, s.client,
		[]string{key},
		rule.Capacity,
		rule.RefillPerSec,
		batch,
		s.keyTTL.Milliseconds(),
	).Int64Slice()
	if err != nil {
		return domain.LeaseResult{}, fmt.Errorf("ratelimit lease %q: %w", key, err)
	}
	if len(res) != 3 {
		return domain.LeaseResult{}, fmt.Errorf("ratelimit lease %q: unexpected script reply length %d", key, len(res))
	}

	return domain.LeaseResult{
		Granted:    res[0],
		Remaining:  res[1],
		RetryAfter: time.Duration(res[2]) * time.Millisecond,
	}, nil
}

// Close releases the dedicated client (no-op when constructed via the
// test seam).
func (s *RedisTokenBucketStore) Close() error {
	if s.closer == nil {
		return nil
	}
	return s.closer()
}

// Compile-time assertion.
var _ domain.TokenBucketStore = (*RedisTokenBucketStore)(nil)
