package ratelimit

import (
	"sync/atomic"
	"time"

	domain "socket-gateway-service/internal/domain/ratelimit"
)

// latencyBucketsNanos are the upper bounds (inclusive) of the decision
// latency histogram, in nanoseconds: 1µs, 5µs, 10µs, 50µs, 100µs, 500µs,
// 1ms, 5ms, then +Inf. The L1-hit path should land in the first buckets.
var latencyBucketsNanos = [...]int64{
	1_000, 5_000, 10_000, 50_000, 100_000, 500_000, 1_000_000, 5_000_000,
}

// AtomicMetrics is a dependency-free domain.Metrics implementation backed
// entirely by lock-free atomic counters — safe to call on the hot path
// with zero allocation and no lock contention. It aggregates globally
// (the `event` label is ignored here); a Prometheus adapter behind the
// same domain.Metrics port would instead use CounterVec/HistogramVec to
// retain the per-event label. Snapshot() exposes the values for tests and
// for a future /metrics or periodic-log exporter.
type AtomicMetrics struct {
	allowed     atomic.Int64
	denied      atomic.Int64
	deniedUser  atomic.Int64
	deniedIP    atomic.Int64
	l1Hits      atomic.Int64
	l2Leases    atomic.Int64
	l2Errors    atomic.Int64
	failOpens   atomic.Int64
	latCount    atomic.Int64
	latSumNanos atomic.Int64
	latBuckets  [len(latencyBucketsNanos) + 1]atomic.Int64
}

// NewAtomicMetrics constructs a zeroed metrics sink.
func NewAtomicMetrics() *AtomicMetrics { return &AtomicMetrics{} }

// ObserveDecision implements domain.Metrics.
func (m *AtomicMetrics) ObserveDecision(_ string, allowed bool, limitedBy domain.LimitedBy, latency time.Duration) {
	if allowed {
		m.allowed.Add(1)
	} else {
		m.denied.Add(1)
		switch limitedBy {
		case domain.LimitedByUser:
			m.deniedUser.Add(1)
		case domain.LimitedByIP:
			m.deniedIP.Add(1)
		}
	}
	n := latency.Nanoseconds()
	m.latCount.Add(1)
	m.latSumNanos.Add(n)
	m.latBuckets[bucketIndex(n)].Add(1)
}

func bucketIndex(n int64) int {
	for i, ub := range latencyBucketsNanos {
		if n <= ub {
			return i
		}
	}
	return len(latencyBucketsNanos) // +Inf overflow bucket
}

func (m *AtomicMetrics) IncL1Hit(string)    { m.l1Hits.Add(1) }
func (m *AtomicMetrics) IncL2Lease(string)  { m.l2Leases.Add(1) }
func (m *AtomicMetrics) IncL2Error(string)  { m.l2Errors.Add(1) }
func (m *AtomicMetrics) IncFailOpen(string) { m.failOpens.Add(1) }

// Snapshot is a point-in-time copy of the counters.
type Snapshot struct {
	Allowed    int64
	Denied     int64
	DeniedUser int64
	DeniedIP   int64
	L1Hits     int64
	L2Leases   int64
	L2Errors   int64
	FailOpens  int64
	LatCount   int64
	LatSum     time.Duration
}

// L1HitRatio is L1 hits / (L1 hits + L2 leases); 0 when there is no
// traffic yet.
func (s Snapshot) L1HitRatio() float64 {
	total := s.L1Hits + s.L2Leases
	if total == 0 {
		return 0
	}
	return float64(s.L1Hits) / float64(total)
}

// Snapshot reads the current counters.
func (m *AtomicMetrics) Snapshot() Snapshot {
	return Snapshot{
		Allowed:    m.allowed.Load(),
		Denied:     m.denied.Load(),
		DeniedUser: m.deniedUser.Load(),
		DeniedIP:   m.deniedIP.Load(),
		L1Hits:     m.l1Hits.Load(),
		L2Leases:   m.l2Leases.Load(),
		L2Errors:   m.l2Errors.Load(),
		FailOpens:  m.failOpens.Load(),
		LatCount:   m.latCount.Load(),
		LatSum:     time.Duration(m.latSumNanos.Load()),
	}
}

// Compile-time assertion.
var _ domain.Metrics = (*AtomicMetrics)(nil)
