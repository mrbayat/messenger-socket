package breaker

import (
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"socket-gateway-service/internal/infrastructure/grpc/resilience"
)

// fakeClock is a deterministic, mutable time source for the breaker's
// injected `now`. It is safe for concurrent use so it can back the
// concurrency tests too.
type fakeClock struct {
	mu sync.Mutex
	t  time.Time
}

func newFakeClock() *fakeClock {
	return &fakeClock{t: time.Unix(1_700_000_000, 0)}
}

func (c *fakeClock) now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.t
}

func (c *fakeClock) advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.t = c.t.Add(d)
}

func defaultSettings() Settings {
	return Settings{
		FailureThreshold:    3,
		SuccessThreshold:    2,
		OpenTimeout:         10 * time.Second,
		HalfOpenMaxRequests: 1,
	}
}

// tripToOpen drives a closed breaker to Open by recording FailureThreshold
// consecutive failures. It returns nothing; the breaker is left Open.
func tripToOpen(t *testing.T, b *Breaker) {
	t.Helper()
	for i := 0; i < b.settings.FailureThreshold; i++ {
		gen, err := b.Allow()
		require.NoError(t, err, "closed breaker must admit calls while tripping")
		b.Record(gen, true)
	}
}

func TestNewBreaker_Defaults(t *testing.T) {
	// nil metrics + nil clock must not panic and must default sensibly.
	b := NewBreaker("svc", defaultSettings(), nil, nil)
	require.NotNil(t, b)
	assert.NotNil(t, b.metrics)
	assert.NotNil(t, b.now)

	gen, err := b.Allow()
	require.NoError(t, err)
	assert.Equal(t, uint64(0), gen, "closed breaker starts at generation 0")
}

func TestBreaker_ClosedPassesThrough(t *testing.T) {
	b := NewBreaker("svc", defaultSettings(), resilience.NewAtomicMetrics(), newFakeClock().now)
	for i := 0; i < 100; i++ {
		gen, err := b.Allow()
		require.NoError(t, err)
		assert.Equal(t, uint64(0), gen)
		b.Record(gen, false) // success keeps it closed
	}
}

func TestBreaker_SuccessResetsFailureStreak(t *testing.T) {
	b := NewBreaker("svc", defaultSettings(), resilience.NewAtomicMetrics(), newFakeClock().now)

	// Two failures (threshold is 3) then a success must reset the streak,
	// so the breaker never trips.
	for i := 0; i < 10; i++ {
		g1, err := b.Allow()
		require.NoError(t, err)
		b.Record(g1, true)
		g2, err := b.Allow()
		require.NoError(t, err)
		b.Record(g2, true)
		g3, err := b.Allow()
		require.NoError(t, err)
		b.Record(g3, false) // reset
	}
	// Still closed.
	_, err := b.Allow()
	assert.NoError(t, err)
}

func TestBreaker_TripsAfterThreshold(t *testing.T) {
	m := resilience.NewAtomicMetrics()
	clk := newFakeClock()
	b := NewBreaker("svc", defaultSettings(), m, clk.now)

	tripToOpen(t, b)

	// Now Open: within the cooldown every Allow fast-fails.
	_, err := b.Allow()
	assert.ErrorIs(t, err, ErrOpen)

	snap := m.Snapshot()
	assert.Equal(t, int64(1), snap.BreakerOpens, "exactly one open transition")
}

func TestBreaker_OpenRejectsDuringCooldown(t *testing.T) {
	clk := newFakeClock()
	b := NewBreaker("svc", defaultSettings(), resilience.NewAtomicMetrics(), clk.now)
	tripToOpen(t, b)

	// Just before cooldown elapses → still rejects.
	clk.advance(defaultSettings().OpenTimeout - time.Nanosecond)
	_, err := b.Allow()
	assert.ErrorIs(t, err, ErrOpen)
}

func TestBreaker_OpenToHalfOpenAfterCooldown(t *testing.T) {
	m := resilience.NewAtomicMetrics()
	clk := newFakeClock()
	b := NewBreaker("svc", defaultSettings(), m, clk.now)
	tripToOpen(t, b)

	// Cooldown elapsed → first Allow transitions to HalfOpen and admits
	// exactly one probe.
	clk.advance(defaultSettings().OpenTimeout)
	gen, err := b.Allow()
	require.NoError(t, err, "first probe after cooldown must be admitted")

	// A second concurrent probe is rejected: HalfOpenMaxRequests == 1.
	_, err2 := b.Allow()
	assert.ErrorIs(t, err2, ErrOpen, "half-open admits only HalfOpenMaxRequests probes")

	assert.Equal(t, int64(1), m.Snapshot().BreakerHalfOpens)

	// Record uses the probe's generation.
	_ = gen
}

func TestBreaker_HalfOpenSuccessThresholdCloses(t *testing.T) {
	m := resilience.NewAtomicMetrics()
	clk := newFakeClock()
	s := defaultSettings()
	s.HalfOpenMaxRequests = 5 // allow enough probes for SuccessThreshold
	b := NewBreaker("svc", s, m, clk.now)
	tripToOpen(t, b)
	clk.advance(s.OpenTimeout)

	// SuccessThreshold successful probes must close the breaker.
	for i := 0; i < s.SuccessThreshold; i++ {
		gen, err := b.Allow()
		require.NoError(t, err)
		b.Record(gen, false)
	}

	// Closed again: generation 0-based passthrough (no ErrOpen).
	_, err := b.Allow()
	assert.NoError(t, err)
	assert.Equal(t, int64(1), m.Snapshot().BreakerCloses)
}

func TestBreaker_HalfOpenFailureReopens(t *testing.T) {
	m := resilience.NewAtomicMetrics()
	clk := newFakeClock()
	b := NewBreaker("svc", defaultSettings(), m, clk.now)
	tripToOpen(t, b)
	clk.advance(defaultSettings().OpenTimeout)

	// Admitted probe fails → immediate re-open.
	gen, err := b.Allow()
	require.NoError(t, err)
	b.Record(gen, true)

	// Back to Open (within new cooldown → rejects).
	_, err = b.Allow()
	assert.ErrorIs(t, err, ErrOpen)

	snap := m.Snapshot()
	assert.Equal(t, int64(2), snap.BreakerOpens, "initial trip + re-open on probe failure")
}

func TestBreaker_StaleGenerationRecordIgnored(t *testing.T) {
	clk := newFakeClock()
	b := NewBreaker("svc", defaultSettings(), resilience.NewAtomicMetrics(), clk.now)

	// Admit a call in Closed (generation 0), but do not record yet.
	staleGen, err := b.Allow()
	require.NoError(t, err)
	assert.Equal(t, uint64(0), staleGen)

	// Trip the breaker via other calls; this bumps the generation.
	tripToOpen(t, b)

	// The straggler now records a success under the old generation. It
	// must be ignored — it belongs to a superseded state window.
	b.Record(staleGen, false)

	// Still Open (a success under the current generation would not exist
	// here anyway, but the stale record must not have closed anything).
	_, err = b.Allow()
	assert.ErrorIs(t, err, ErrOpen)
}

func TestBreaker_RecordFailureThenSuccessDoesNotOverDecrementInFlight(t *testing.T) {
	// Recording an outcome for a probe when halfOpenInFlight is already 0
	// must not underflow. Drive to half-open, then record twice.
	clk := newFakeClock()
	s := defaultSettings()
	s.HalfOpenMaxRequests = 2
	s.SuccessThreshold = 5
	b := NewBreaker("svc", s, resilience.NewAtomicMetrics(), clk.now)
	tripToOpen(t, b)
	clk.advance(s.OpenTimeout)

	gen, err := b.Allow()
	require.NoError(t, err)
	b.Record(gen, false)
	// Record again with the same (now current) generation: half-open
	// in-flight is 0 but must not panic / underflow.
	b.Record(gen, false)
}

// Concurrency smoke test: many goroutines hammering Allow/Record must not
// race or deadlock. Run with -race to catch data races.
func TestBreaker_ConcurrentAccess(t *testing.T) {
	b := NewBreaker("svc", defaultSettings(), resilience.NewAtomicMetrics(), newFakeClock().now)
	const n = 500
	var wg sync.WaitGroup
	wg.Add(n)
	for i := 0; i < n; i++ {
		go func(i int) {
			defer wg.Done()
			gen, err := b.Allow()
			if err != nil {
				return
			}
			b.Record(gen, i%2 == 0)
		}(i)
	}
	wg.Wait()
}
