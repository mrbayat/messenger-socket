package retry

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

func backoffPolicy() Policy {
	return Policy{
		InitialBackoff: 100 * time.Millisecond,
		MaxBackoff:     2 * time.Second,
		Multiplier:     2,
	}
}

func TestExponentialBase(t *testing.T) {
	p := backoffPolicy()
	tests := []struct {
		attempt int
		want    time.Duration
	}{
		{attempt: 1, want: 100 * time.Millisecond}, // Initial * 2^0
		{attempt: 2, want: 200 * time.Millisecond}, // Initial * 2^1
		{attempt: 3, want: 400 * time.Millisecond}, // Initial * 2^2
		{attempt: 4, want: 800 * time.Millisecond}, // Initial * 2^3
		{attempt: 5, want: 1600 * time.Millisecond},
		{attempt: 6, want: 2 * time.Second}, // capped at MaxBackoff
		{attempt: 100, want: 2 * time.Second},
	}
	for _, tc := range tests {
		assert.Equal(t, tc.want, exponentialBase(tc.attempt, p), "attempt %d", tc.attempt)
	}
}

func TestExponentialBase_OverflowGuarded(t *testing.T) {
	p := Policy{
		InitialBackoff: time.Hour,
		MaxBackoff:     24 * time.Hour,
		Multiplier:     1e18,
	}
	// A gigantic multiplier at a high attempt would overflow float; the
	// guard must clamp to MaxBackoff rather than return a negative/huge
	// duration.
	assert.Equal(t, 24*time.Hour, exponentialBase(50, p))
}

func TestBackoff_JitterNone(t *testing.T) {
	p := backoffPolicy()
	p.Jitter = JitterNone
	assert.Equal(t, 100*time.Millisecond, backoff(1, p, 0))
	assert.Equal(t, 200*time.Millisecond, backoff(2, p, 0))
}

func TestBackoff_JitterFullStaysInRange(t *testing.T) {
	p := backoffPolicy()
	p.Jitter = JitterFull
	for i := 0; i < 1000; i++ {
		d := backoff(3, p, 0) // base for attempt 3 == 400ms
		assert.GreaterOrEqual(t, d, time.Duration(0))
		assert.LessOrEqual(t, d, 400*time.Millisecond)
	}
}

func TestBackoff_JitterDecorrelatedStaysInRange(t *testing.T) {
	p := backoffPolicy()
	p.Jitter = JitterDecorrelated

	// First step (prev == 0): high collapses to InitialBackoff, so result
	// is exactly InitialBackoff.
	assert.Equal(t, p.InitialBackoff, backoff(1, p, 0))

	// Subsequent step: within [InitialBackoff, min(MaxBackoff, prev*3)].
	prev := 300 * time.Millisecond
	for i := 0; i < 1000; i++ {
		d := backoff(2, p, prev)
		assert.GreaterOrEqual(t, d, p.InitialBackoff)
		assert.LessOrEqual(t, d, p.MaxBackoff)
		assert.LessOrEqual(t, d, prev*3)
	}
}

func TestBackoff_JitterDecorrelatedCappedByMaxBackoff(t *testing.T) {
	p := backoffPolicy()
	p.Jitter = JitterDecorrelated
	// prev*3 far exceeds MaxBackoff → result must never exceed MaxBackoff.
	prev := 10 * time.Second
	for i := 0; i < 1000; i++ {
		assert.LessOrEqual(t, backoff(5, p, prev), p.MaxBackoff)
	}
}

func TestRandDuration(t *testing.T) {
	// high <= low returns low (fixed delay).
	assert.Equal(t, 5*time.Second, randDuration(5*time.Second, 5*time.Second))
	assert.Equal(t, 5*time.Second, randDuration(5*time.Second, time.Second))

	// Normal range stays within bounds.
	for i := 0; i < 1000; i++ {
		d := randDuration(time.Second, 2*time.Second)
		assert.GreaterOrEqual(t, d, time.Second)
		assert.LessOrEqual(t, d, 2*time.Second)
	}
}

func TestSleep(t *testing.T) {
	// Non-positive duration returns immediately, respecting ctx state.
	assert.True(t, sleep(context.Background(), 0))

	cancelled, cancel := context.WithCancel(context.Background())
	cancel()
	assert.False(t, sleep(cancelled, 0), "non-positive delay reports ctx error")

	// Positive delay fully elapses.
	assert.True(t, sleep(context.Background(), time.Millisecond))

	// Positive delay interrupted by ctx cancellation returns false.
	ctx, cancel2 := context.WithCancel(context.Background())
	cancel2()
	assert.False(t, sleep(ctx, time.Hour))
}
