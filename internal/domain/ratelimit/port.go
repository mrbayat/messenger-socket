package ratelimit

import (
	"context"
	"time"
)

// RateLimiter is the port the delivery/application rings call to decide
// whether an event may proceed. It is implemented by the infrastructure
// TieredRateLimiter (L1 lease cache + L2 store) and composes the
// per-user and per-IP buckets internally.
//
// Contract:
//   - Returns (Decision{Allowed:true}, nil) for allowed events and for
//     events with no active rule (pass-through).
//   - Returns (Decision{Allowed:false,...}, nil) for a genuine rejection,
//     with LimitedBy + RetryAfter populated.
//   - Returns a non-nil error ONLY when the authoritative L2 store could
//     not be reached (after the L1 fast path missed). The application
//     ring translates that error into fail-open (allow); the limiter
//     itself does NOT decide the fail-open policy — that ownership lives
//     one ring out so it can also emit the metric + sampled warning.
type RateLimiter interface {
	Allow(ctx context.Context, event, userID, ip string) (Decision, error)
}

// LeaseResult is the outcome of one atomic lease against the L2 store: a
// grant of whole tokens carved out of the global bucket, the remaining
// global tokens (approx, for observability), and — when the grant was
// zero — how long until at least one token is available.
type LeaseResult struct {
	// Granted is the number of whole tokens leased to the caller this
	// round (0 .. batch). Zero means the global bucket is empty.
	Granted int64

	// Remaining is the global bucket's token count after the lease
	// (floored). Informational.
	Remaining int64

	// RetryAfter is populated only when Granted == 0: the wait until the
	// global bucket refills to >= 1 token.
	RetryAfter time.Duration
}

// TokenBucketStore is the port the infrastructure L2 (Redis) adapter
// implements. It performs ONE atomic lease of up to `batch` whole tokens
// from the global bucket identified by key, applying the rule's refill
// using the STORE's own clock (skew-free across instances).
//
// Implementations MUST be atomic per call (single round-trip Lua) so
// concurrent leases from N instances against the same key can never
// over-grant beyond the global capacity. A non-nil error signals the
// store was unreachable/timed out; the caller fails open.
type TokenBucketStore interface {
	Lease(ctx context.Context, key string, rule Rule, batch int) (LeaseResult, error)
}
