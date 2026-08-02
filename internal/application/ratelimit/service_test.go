package ratelimit

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"

	domain "socket-gateway-service/internal/domain/ratelimit"
)

// mockLimiter is a hand-written domain.RateLimiter whose response is
// fully scripted per test. It records how many times Allow was called.
type mockLimiter struct {
	decision domain.Decision
	err      error
	calls    int
}

func (m *mockLimiter) Allow(_ context.Context, _, _, _ string) (domain.Decision, error) {
	m.calls++
	return m.decision, m.err
}

// recordingMetrics captures the last ObserveDecision call and counts the
// per-dimension increments so tests can assert observability behaviour.
type recordingMetrics struct {
	observeCalls  int
	lastAllowed   bool
	lastLimitedBy domain.LimitedBy
	lastLatency   time.Duration
	failOpenCount int32
}

func (m *recordingMetrics) ObserveDecision(_ string, allowed bool, limitedBy domain.LimitedBy, latency time.Duration) {
	m.observeCalls++
	m.lastAllowed = allowed
	m.lastLimitedBy = limitedBy
	m.lastLatency = latency
}
func (m *recordingMetrics) IncL1Hit(string)    {}
func (m *recordingMetrics) IncL2Lease(string)  {}
func (m *recordingMetrics) IncL2Error(string)  {}
func (m *recordingMetrics) IncFailOpen(string) { atomic.AddInt32(&m.failOpenCount, 1) }

func TestAllow_DisabledIsPassthrough(t *testing.T) {
	lim := &mockLimiter{decision: domain.Deny(domain.LimitedByUser, 0, time.Second)}
	m := &recordingMetrics{}
	s := NewService(lim, m, false, 1, 1)

	dec := s.Allow(context.Background(), "MSG", "u1", "1.2.3.4")
	assert.True(t, dec.Allowed, "disabled service always allows")
	assert.Equal(t, 0, lim.calls, "disabled service must not call the limiter")
	assert.Equal(t, 0, m.observeCalls, "disabled service emits no metrics")
}

func TestAllow_AllowedDecisionPassedThrough(t *testing.T) {
	lim := &mockLimiter{decision: domain.Allow()}
	m := &recordingMetrics{}
	s := NewService(lim, m, true, 1, 1)

	dec := s.Allow(context.Background(), "MSG", "u1", "1.2.3.4")
	assert.True(t, dec.Allowed)
	assert.Equal(t, 1, lim.calls)
	assert.Equal(t, 1, m.observeCalls)
	assert.True(t, m.lastAllowed)
	assert.Equal(t, domain.LimitedByNone, m.lastLimitedBy)
}

func TestAllow_DeniedDecisionPassedThrough(t *testing.T) {
	denied := domain.Deny(domain.LimitedByUser, 3, 250*time.Millisecond)
	lim := &mockLimiter{decision: denied}
	m := &recordingMetrics{}
	s := NewService(lim, m, true, 1, 1)

	dec := s.Allow(context.Background(), "MSG", "u1", "1.2.3.4")
	assert.False(t, dec.Allowed)
	assert.Equal(t, domain.LimitedByUser, dec.LimitedBy)
	assert.Equal(t, 250*time.Millisecond, dec.RetryAfter)
	assert.Equal(t, 1, m.observeCalls)
	assert.False(t, m.lastAllowed)
	assert.Equal(t, domain.LimitedByUser, m.lastLimitedBy)
}

func TestAllow_StoreErrorFailsOpen(t *testing.T) {
	lim := &mockLimiter{
		decision: domain.Deny(domain.LimitedByIP, 0, time.Second), // must be ignored
		err:      errors.New("redis unreachable"),
	}
	m := &recordingMetrics{}
	s := NewService(lim, m, true, 1, 1)

	dec := s.Allow(context.Background(), "MSG", "u1", "1.2.3.4")
	assert.True(t, dec.Allowed, "an L2 store error must fail open (allow)")
	assert.Equal(t, int32(1), atomic.LoadInt32(&m.failOpenCount))
	// The observed decision on fail-open is an allow limited by nobody.
	assert.Equal(t, 1, m.observeCalls)
	assert.True(t, m.lastAllowed)
	assert.Equal(t, domain.LimitedByNone, m.lastLimitedBy)
}

func TestEnabled(t *testing.T) {
	assert.True(t, NewService(&mockLimiter{}, nil, true, 1, 1).Enabled())
	assert.False(t, NewService(&mockLimiter{}, nil, false, 1, 1).Enabled())
}

func TestNewService_NilMetricsDefaultsToNoop(t *testing.T) {
	lim := &mockLimiter{decision: domain.Allow()}
	s := NewService(lim, nil, true, 1, 1)
	assert.NotPanics(t, func() {
		s.Allow(context.Background(), "MSG", "u1", "1.2.3.4")
	})
}

func TestSampled(t *testing.T) {
	s := &Service{}

	// n <= 1 always samples.
	var c0 atomic.Uint64
	for i := 0; i < 5; i++ {
		assert.True(t, s.sampled(&c0, 0))
	}
	var c1 atomic.Uint64
	for i := 0; i < 5; i++ {
		assert.True(t, s.sampled(&c1, 1))
	}

	// n == 3 samples exactly 1 in 3 (on the 3rd, 6th, ... call).
	var c3 atomic.Uint64
	got := make([]bool, 6)
	for i := 0; i < 6; i++ {
		got[i] = s.sampled(&c3, 3)
	}
	assert.Equal(t, []bool{false, false, true, false, false, true}, got)
}

func TestAllow_LatencyObserved(t *testing.T) {
	lim := &mockLimiter{decision: domain.Allow()}
	m := &recordingMetrics{}
	s := NewService(lim, m, true, 1, 1)

	s.Allow(context.Background(), "MSG", "u1", "1.2.3.4")
	assert.GreaterOrEqual(t, m.lastLatency, time.Duration(0), "latency is measured and observed")
}

var _ domain.RateLimiter = (*mockLimiter)(nil)
var _ domain.Metrics = (*recordingMetrics)(nil)
