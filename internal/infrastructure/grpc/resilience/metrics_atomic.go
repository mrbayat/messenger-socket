package resilience

import "sync/atomic"

// AtomicMetrics is a dependency-free Metrics implementation backed
// entirely by lock-free atomic counters — safe on the RPC hot path with
// zero allocation and no lock contention. It aggregates globally (the
// service/method labels are ignored here); a Prometheus adapter behind
// the same Metrics port would instead use CounterVec to retain them.
// Snapshot() exposes the values for tests and a periodic-log exporter.
type AtomicMetrics struct {
	retryAttempts        atomic.Int64
	retryExhausted       atomic.Int64
	breakerShortCircuits atomic.Int64
	breakerOpens         atomic.Int64
	breakerCloses        atomic.Int64
	breakerHalfOpens     atomic.Int64
}

// NewAtomicMetrics constructs a zeroed metrics sink.
func NewAtomicMetrics() *AtomicMetrics { return &AtomicMetrics{} }

// IncRetryAttempt implements Metrics.
func (m *AtomicMetrics) IncRetryAttempt(string, string) { m.retryAttempts.Add(1) }

// ObserveRetryExhausted implements Metrics.
func (m *AtomicMetrics) ObserveRetryExhausted(string, string) { m.retryExhausted.Add(1) }

// IncBreakerShortCircuit implements Metrics.
func (m *AtomicMetrics) IncBreakerShortCircuit(string) { m.breakerShortCircuits.Add(1) }

// ObserveBreakerTransition implements Metrics. Counts the destination
// state so opens/closes/half-opens can be read independently.
func (m *AtomicMetrics) ObserveBreakerTransition(_, _, to string) {
	switch to {
	case StateOpen:
		m.breakerOpens.Add(1)
	case StateClosed:
		m.breakerCloses.Add(1)
	case StateHalfOpen:
		m.breakerHalfOpens.Add(1)
	}
}

// State label constants shared by producers (the breaker) and this sink
// so the two never drift out of sync.
const (
	StateClosed   = "closed"
	StateOpen     = "open"
	StateHalfOpen = "half-open"
)

// Snapshot is a point-in-time copy of the counters.
type Snapshot struct {
	RetryAttempts        int64
	RetryExhausted       int64
	BreakerShortCircuits int64
	BreakerOpens         int64
	BreakerCloses        int64
	BreakerHalfOpens     int64
}

// Snapshot reads the current counters.
func (m *AtomicMetrics) Snapshot() Snapshot {
	return Snapshot{
		RetryAttempts:        m.retryAttempts.Load(),
		RetryExhausted:       m.retryExhausted.Load(),
		BreakerShortCircuits: m.breakerShortCircuits.Load(),
		BreakerOpens:         m.breakerOpens.Load(),
		BreakerCloses:        m.breakerCloses.Load(),
		BreakerHalfOpens:     m.breakerHalfOpens.Load(),
	}
}

// Compile-time assertion.
var _ Metrics = (*AtomicMetrics)(nil)
