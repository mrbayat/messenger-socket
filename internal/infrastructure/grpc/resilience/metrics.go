// Package resilience holds the shared observability port for the
// gateway's gRPC client-resilience interceptors (retry + circuit
// breaker). The retry and breaker packages emit events through the
// Metrics interface; the manager injects one concrete sink at dial time.
//
// LAYER CHOICE: this port lives in the infrastructure ring, NOT in
// domain. The domain ratelimit Metrics port sits in domain because both
// the application service and infra depend on it. gRPC resilience is
// consumed ONLY inside the infrastructure ring (manager/retry/breaker) —
// nothing in domain or application knows the breaker exists — so placing
// the port in domain would be an inward-violating up-import with no
// consumer. The interface, Noop default, atomic adapter, and Snapshot()
// still follow the exact SHAPE of internal/domain/ratelimit/metrics.go.
//
// State-transition labels cross the port as plain strings so this package
// imports neither retry nor breaker (both import this one — no cycle).
package resilience

// Metrics is the sink for retry and circuit-breaker events. All methods
// must be safe for concurrent use and cheap enough for the RPC hot path;
// the NoopMetrics default compiles to no-ops. A future Prometheus adapter
// drops in behind this same interface using CounterVec labelled by
// service/method.
type Metrics interface {
	// IncRetryAttempt records that a retriable call is being retried
	// (one increment per retry, not per initial attempt).
	IncRetryAttempt(service, method string)
	// ObserveRetryExhausted records that a retriable call used its last
	// attempt and still failed.
	ObserveRetryExhausted(service, method string)
	// IncBreakerShortCircuit records a call fast-failed by an open (or
	// probe-saturated half-open) breaker before reaching the upstream.
	IncBreakerShortCircuit(service string)
	// ObserveBreakerTransition records a breaker state change. from/to are
	// the lowercase state names ("closed"/"open"/"half-open").
	ObserveBreakerTransition(service, from, to string)
}

// NoopMetrics is the allocation-free default used when no sink is wired.
type NoopMetrics struct{}

func (NoopMetrics) IncRetryAttempt(string, string)                  {}
func (NoopMetrics) ObserveRetryExhausted(string, string)            {}
func (NoopMetrics) IncBreakerShortCircuit(string)                   {}
func (NoopMetrics) ObserveBreakerTransition(string, string, string) {}

// Compile-time assertion.
var _ Metrics = NoopMetrics{}
