package resilience

import (
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestAtomicMetrics_ZeroValueSnapshot(t *testing.T) {
	m := NewAtomicMetrics()
	assert.Equal(t, Snapshot{}, m.Snapshot())
}

func TestAtomicMetrics_CountersIncrement(t *testing.T) {
	m := NewAtomicMetrics()
	m.IncRetryAttempt("svc", "m")
	m.IncRetryAttempt("svc", "m")
	m.ObserveRetryExhausted("svc", "m")
	m.IncBreakerShortCircuit("svc")
	m.IncBreakerShortCircuit("svc")
	m.IncBreakerShortCircuit("svc")

	snap := m.Snapshot()
	assert.Equal(t, int64(2), snap.RetryAttempts)
	assert.Equal(t, int64(1), snap.RetryExhausted)
	assert.Equal(t, int64(3), snap.BreakerShortCircuits)
}

func TestAtomicMetrics_BreakerTransitionsCountByDestination(t *testing.T) {
	m := NewAtomicMetrics()
	m.ObserveBreakerTransition("svc", StateClosed, StateOpen)
	m.ObserveBreakerTransition("svc", StateOpen, StateHalfOpen)
	m.ObserveBreakerTransition("svc", StateHalfOpen, StateClosed)
	m.ObserveBreakerTransition("svc", StateClosed, StateOpen)
	// An unrecognised destination label is ignored (no counter moves).
	m.ObserveBreakerTransition("svc", StateOpen, "bogus")

	snap := m.Snapshot()
	assert.Equal(t, int64(2), snap.BreakerOpens)
	assert.Equal(t, int64(1), snap.BreakerHalfOpens)
	assert.Equal(t, int64(1), snap.BreakerCloses)
}

func TestAtomicMetrics_ConcurrentIncrements(t *testing.T) {
	m := NewAtomicMetrics()
	const goroutines = 100
	const perG = 100
	var wg sync.WaitGroup
	wg.Add(goroutines)
	for i := 0; i < goroutines; i++ {
		go func() {
			defer wg.Done()
			for j := 0; j < perG; j++ {
				m.IncRetryAttempt("svc", "m")
				m.ObserveBreakerTransition("svc", StateClosed, StateOpen)
			}
		}()
	}
	wg.Wait()

	snap := m.Snapshot()
	assert.Equal(t, int64(goroutines*perG), snap.RetryAttempts)
	assert.Equal(t, int64(goroutines*perG), snap.BreakerOpens)
}

func TestNoopMetrics_DoesNothing(t *testing.T) {
	// The noop sink must accept every call without panicking.
	var m Metrics = NoopMetrics{}
	assert.NotPanics(t, func() {
		m.IncRetryAttempt("s", "m")
		m.ObserveRetryExhausted("s", "m")
		m.IncBreakerShortCircuit("s")
		m.ObserveBreakerTransition("s", StateClosed, StateOpen)
	})
}
