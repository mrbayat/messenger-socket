package retry

import (
	"context"
	"math"
	"math/rand/v2"
	"time"
)

// backoff computes the wait before the retry that follows a failed
// attempt. attempt is the 1-based number of the attempt that just failed
// (so the first backoff uses attempt == 1). prev is the previous computed
// backoff, used only by decorrelated jitter.
//
// The exponential base is InitialBackoff * Multiplier^(attempt-1), capped
// at MaxBackoff, then randomised per the policy's jitter strategy.
func backoff(attempt int, p Policy, prev time.Duration) time.Duration {
	base := exponentialBase(attempt, p)

	switch p.Jitter {
	case JitterFull:
		// Uniform in [0, base]. randDuration is inclusive-exclusive but
		// the lost nanosecond at the top is irrelevant for backoff.
		return randDuration(0, base)
	case JitterDecorrelated:
		// min(MaxBackoff, rand[InitialBackoff, prev*3]). Seed the first
		// step from InitialBackoff so prev==0 does not collapse the range.
		low := p.InitialBackoff
		high := max(prev*3, low)
		return min(randDuration(low, high), p.MaxBackoff)
	default: // JitterNone
		return base
	}
}

// exponentialBase returns min(MaxBackoff, InitialBackoff*Multiplier^(attempt-1)),
// guarding against float overflow producing a negative/huge duration.
func exponentialBase(attempt int, p Policy) time.Duration {
	factor := math.Pow(p.Multiplier, float64(attempt-1))
	base := float64(p.InitialBackoff) * factor
	if math.IsInf(base, 0) || base >= float64(p.MaxBackoff) {
		return p.MaxBackoff
	}
	return time.Duration(base)
}

// randDuration returns a uniform random duration in [low, high]. When
// high <= low it returns low (a fixed delay), so callers never need to
// pre-check the range.
func randDuration(low, high time.Duration) time.Duration {
	if high <= low {
		return low
	}
	// rand/v2 has no global lock and needs no seeding.
	return low + time.Duration(rand.Int64N(int64(high-low)+1))
}

// sleep waits for d or until ctx is done, whichever comes first. It
// returns true if the full delay elapsed, false if ctx fired first. The
// timer is always stopped so a cancelled wait leaks nothing.
func sleep(ctx context.Context, d time.Duration) bool {
	if d <= 0 {
		return ctx.Err() == nil
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return true
	case <-ctx.Done():
		return false
	}
}
