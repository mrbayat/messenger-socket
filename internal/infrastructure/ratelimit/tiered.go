package ratelimit

import (
	"context"
	"time"

	domain "socket-gateway-service/internal/domain/ratelimit"
)

// l2KeyPrefix namespaces every limiter key so it never collides with the
// broadcast adapter's keys on the shared Redis cluster.
const l2KeyPrefix = "rl:"

// TieredRateLimiter implements the domain RateLimiter port by composing
// the per-instance L1 lease cache with the authoritative L2 store, and by
// evaluating the per-user bucket then the per-IP safety-net bucket.
//
// It does NOT own the fail-open policy: a store error is returned so the
// application ring can allow + record the metric + sample a warning. The
// tiered limiter's only job is "given identity, is this event within the
// leased/global budget?".
type TieredRateLimiter struct {
	registry domain.Registry
	l1       *InMemoryLeaseCache
	store    domain.TokenBucketStore
	metrics  domain.Metrics
	batch    int
}

// NewTieredRateLimiter wires the limiter. batch (B) is the max whole
// tokens leased from L2 per miss; B=1 degrades to a strict per-event L2
// check, larger B trades a bounded overshoot (≤ B × instances) for fewer
// round-trips. metrics may be nil → NoopMetrics.
func NewTieredRateLimiter(registry domain.Registry, l1 *InMemoryLeaseCache, store domain.TokenBucketStore, metrics domain.Metrics, batch int) *TieredRateLimiter {
	if batch < 1 {
		batch = 1
	}
	if metrics == nil {
		metrics = domain.NoopMetrics{}
	}
	return &TieredRateLimiter{registry: registry, l1: l1, store: store, metrics: metrics, batch: batch}
}

// Allow implements domain.RateLimiter. Pass-through for events with no
// active rule. User bucket first (cheaper to trip on abuse), then the IP
// safety-net; rejects on the first exhausted dimension.
func (t *TieredRateLimiter) Allow(ctx context.Context, event, userID, ip string) (domain.Decision, error) {
	rule, ok := t.registry.RuleFor(event)
	if !ok {
		return domain.Allow(), nil // unlisted event → no limit
	}
	cost := int64(rule.EffectiveCost())

	// (1) per-user bucket.
	allowed, remaining, retry, err := t.checkDimension(ctx, event, userID, false, rule, cost)
	if err != nil {
		return domain.Decision{}, err
	}
	if !allowed {
		return domain.Deny(domain.LimitedByUser, remaining, retry), nil
	}

	// (2) per-IP safety-net (skip when IP is unknown — never key on "").
	// NOTE: a user token was already consumed above; if the IP bucket now
	// trips, that token is spent on a rejected event. This is inherent to
	// sequential token buckets and bounded/benign for chat (documented in
	// the README).
	if ip != "" {
		ipRule := rule.ForIP()
		allowed, remaining, retry, err = t.checkDimension(ctx, event, ip, true, ipRule, cost)
		if err != nil {
			return domain.Decision{}, err
		}
		if !allowed {
			return domain.Deny(domain.LimitedByIP, remaining, retry), nil
		}
	}

	return domain.Allow(), nil
}

// checkDimension resolves ONE bucket (user or IP). Fast path: consume from
// L1 with zero I/O and zero allocation. Miss: lease a batch from L2, refill
// L1, retry the local consume. The "rl:..." string is built ONLY on the
// miss path.
func (t *TieredRateLimiter) checkDimension(
	ctx context.Context,
	event, id string,
	isIP bool,
	rule domain.Rule,
	cost int64,
) (allowed bool, remaining int64, retry time.Duration, err error) {
	k := bucketKey{event: event, id: id, isIP: isIP}
	now := time.Now().UnixNano()

	// HOT PATH — L1 lease hit, no Redis, no allocation.
	if t.l1.tryConsume(k, cost, now) {
		t.metrics.IncL1Hit(event)
		return true, -1, 0, nil
	}

	// MISS — lease a batch from the authoritative store.
	t.metrics.IncL2Lease(event)
	lr, err := t.store.Lease(ctx, l2Key(event, id, isIP), rule, t.batch)
	if err != nil {
		t.metrics.IncL2Error(event)
		return false, 0, 0, err // → application fails open
	}
	if lr.Granted > 0 {
		t.l1.grant(k, lr.Granted, now)
		if t.l1.tryConsume(k, cost, now) {
			return true, lr.Remaining, 0, nil
		}
	}
	// Granted < cost (or 0): genuinely limited.
	return false, lr.Remaining, lr.RetryAfter, nil
}

// l2Key builds the namespaced bucket key. Called only on the L1-miss path,
// so its allocation is off the hot path.
//
//	rl:{event}:u:{userID}   (per-user bucket)
//	rl:{event}:ip:{ip}      (per-IP safety-net bucket)
func l2Key(event, id string, isIP bool) string {
	kind := "u"
	if isIP {
		kind = "ip"
	}
	return l2KeyPrefix + event + ":" + kind + ":" + id
}

// Compile-time assertion.
var _ domain.RateLimiter = (*TieredRateLimiter)(nil)
