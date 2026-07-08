package ratelimit

import "time"

// Metrics is the observability port for the limiter. It is a pure
// interface (no Prometheus/OTel import) so it lives in the domain ring and
// both the infrastructure tiered limiter and the application service can
// depend on it inward. Infrastructure supplies the concrete adapter
// (atomic counters today; a Prometheus CounterVec/Histogram adapter drops
// in behind this same interface).
//
// The `event` label lets adapters break counters down per event; adapters
// concerned about cardinality may bucket or drop it.
type Metrics interface {
	// ObserveDecision records one final decision and the end-to-end
	// limiter latency. limitedBy is LimitedByNone on an allow.
	ObserveDecision(event string, allowed bool, limitedBy LimitedBy, latency time.Duration)

	// IncL1Hit records a per-dimension L1 lease hit (no Redis I/O).
	IncL1Hit(event string)

	// IncL2Lease records a per-dimension lease call issued to L2.
	IncL2Lease(event string)

	// IncL2Error records an L2 lease failure / timeout.
	IncL2Error(event string)

	// IncFailOpen records a fail-open activation (L2 unreachable → allow).
	IncFailOpen(event string)
}

// NoopMetrics is the do-nothing Metrics used when observability is not
// wired. Every method is inlinable and allocation-free, keeping the hot
// path clean when metrics are disabled.
type NoopMetrics struct{}

func (NoopMetrics) ObserveDecision(string, bool, LimitedBy, time.Duration) {}
func (NoopMetrics) IncL1Hit(string)                                        {}
func (NoopMetrics) IncL2Lease(string)                                      {}
func (NoopMetrics) IncL2Error(string)                                      {}
func (NoopMetrics) IncFailOpen(string)                                     {}

// Compile-time assertion.
var _ Metrics = NoopMetrics{}
