// Package ratelimit is the innermost (domain) ring of the per-event
// rate limiter. It holds the value objects (Rule, Decision, LeaseResult),
// the rules registry abstraction, and the two ports the outer rings
// implement/consume (RateLimiter, TokenBucketStore). It imports NOTHING
// from infrastructure — no go-redis, no socket.io, no config package —
// so the limiting rules stay independently testable and a transport /
// store swap never ripples inward.
//
// Concept: a per-key token bucket. Each bucket has a capacity (burst
// ceiling) and refills at RefillPerSec tokens/second. An event of a
// given Cost consumes that many tokens; when the bucket cannot cover the
// cost the event is limited and a RetryAfter hint is produced.
package ratelimit

import "time"

// Rule is the token-bucket policy for one event on one key dimension.
// It is a pure value object — construct it, validate it, pass it by
// value. Zero network, zero clock: the actual bucket arithmetic that
// needs "now" lives in the store (authoritative, server-clock based).
type Rule struct {
	// Capacity is the maximum number of tokens the bucket holds — the
	// burst ceiling. Must be > 0 for an active rule.
	Capacity float64

	// RefillPerSec is the steady-state refill rate in tokens per second.
	// Must be > 0 for an active rule.
	RefillPerSec float64

	// Cost is the number of tokens a single occurrence of the event
	// consumes. Default 1; weighted events (expensive operations) set
	// cost > 1 to consume proportionally. Must be >= 1.
	Cost int

	// IPMultiplier scales this rule into its coarser per-IP safety-net
	// sibling: the IP bucket is more generous because a NAT/CGNAT/shared
	// network legitimately hosts many users behind one address. Applied
	// to Capacity and RefillPerSec. Must be >= 1 (an IP limit tighter
	// than the per-user limit would be nonsensical). Default 3.
	IPMultiplier float64
}

// Valid reports whether the rule describes an ACTIVE limit. A zero-value
// or non-positive rule is treated as "no limit for this event"
// (pass-through) rather than "block everything" — fail-open is the
// product stance and an unconfigured rule must never freeze an event.
func (r Rule) Valid() bool {
	return r.Capacity > 0 && r.RefillPerSec > 0 && r.EffectiveCost() >= 1
}

// EffectiveCost returns Cost, defaulting a non-positive Cost to 1 so a
// misconfigured rule degrades to "1 token per event" rather than 0
// (which would make every event free).
func (r Rule) EffectiveCost() int {
	if r.Cost < 1 {
		return 1
	}
	return r.Cost
}

// ForIP derives the per-IP safety-net rule from this per-user rule by
// scaling capacity and refill by IPMultiplier (>= 1). Cost is carried
// through unchanged. A multiplier < 1 is clamped to 1 defensively.
func (r Rule) ForIP() Rule {
	m := r.IPMultiplier
	if m < 1 {
		m = 1
	}
	return Rule{
		Capacity:     r.Capacity * m,
		RefillPerSec: r.RefillPerSec * m,
		Cost:         r.Cost,
		IPMultiplier: r.IPMultiplier,
	}
}

// LimitedBy names which key dimension tripped a rejection. Empty on an
// allowed decision.
type LimitedBy string

const (
	// LimitedByNone is the zero value — the decision was allowed.
	LimitedByNone LimitedBy = ""
	// LimitedByUser means the per-user bucket was exhausted.
	LimitedByUser LimitedBy = "user"
	// LimitedByIP means the per-IP safety-net bucket was exhausted.
	LimitedByIP LimitedBy = "ip"
)

// Decision is the outcome the application/delivery rings act on. Value
// object; no methods with side effects.
type Decision struct {
	// Allowed is the verdict: true → dispatch the event, false → drop it.
	Allowed bool

	// Remaining is the approximate tokens left in the tripped/last
	// evaluated bucket (informational; L1-leased so approximate).
	Remaining int64

	// RetryAfter is how long the client should wait before retrying the
	// event. Zero on an allowed decision.
	RetryAfter time.Duration

	// LimitedBy names the dimension that caused a rejection (user | ip),
	// or LimitedByNone when Allowed.
	LimitedBy LimitedBy
}

// Allow is the canonical allowed decision (no retry, no limiter).
func Allow() Decision { return Decision{Allowed: true} }

// Deny builds a rejected decision for the given dimension.
func Deny(by LimitedBy, remaining int64, retryAfter time.Duration) Decision {
	return Decision{Allowed: false, Remaining: remaining, RetryAfter: retryAfter, LimitedBy: by}
}
