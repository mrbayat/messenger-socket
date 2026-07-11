// Package breaker is a small, dependency-free circuit breaker for the
// gateway's outbound gRPC clients, exposed as a UnaryClientInterceptor.
// One *Breaker is created per connection (== per downstream service), so
// a failing dependency trips only its own breaker and never starves the
// others.
//
// The breaker sits as the OUTERMOST interceptor, above retry, so an open
// breaker short-circuits before any retry attempts run, and it observes
// exactly one outcome per logical call (the final result of the retried
// operation) rather than each individual attempt.
//
// CONCURRENCY: every field is guarded by a single sync.Mutex. Each RPC
// takes the lock twice (Allow before, Record after) — negligible next to
// network latency, and the only correct way to move state + counters +
// timers together atomically. A `generation` counter makes transitions
// safe under concurrency: a result produced in one state window carries
// the generation it was admitted under, and Record ignores it if the
// breaker has since moved on. That prevents a straggler from a previous
// window from corrupting the current counts, and guarantees the
// Open->HalfOpen transition admits exactly one bounded burst of probes
// rather than letting every waiting goroutine slip through.
package breaker

import (
	"errors"
	"sync"
	"time"

	"socket-gateway-service/internal/infrastructure/grpc/resilience"
	"socket-gateway-service/pkg/logger"
)

// State is the breaker's current mode.
type State uint8

const (
	// StateClosed passes calls through and counts consecutive failures.
	StateClosed State = iota
	// StateOpen fast-fails every call until the open timeout elapses.
	StateOpen
	// StateHalfOpen admits a bounded number of probe calls to test
	// recovery.
	StateHalfOpen
)

// label returns the lowercase name used in logs and metrics. It matches
// the resilience.State* constants so producer and sink never drift.
func (s State) label() string {
	switch s {
	case StateOpen:
		return resilience.StateOpen
	case StateHalfOpen:
		return resilience.StateHalfOpen
	default:
		return resilience.StateClosed
	}
}

// ErrOpen is returned by Allow when the call must be rejected without
// touching the upstream. The interceptor translates it into a gRPC
// status; callers of the breaker package match on it directly.
var ErrOpen = errors.New("circuit breaker open")

// Settings is the resolved, validated breaker configuration. Construct it
// from config.BreakerPolicyConfig in the manager; this package reads no
// env. now is injected so tests can drive time deterministically; the
// interceptor leaves it nil to use time.Now.
type Settings struct {
	// FailureThreshold is the number of consecutive failures in Closed
	// that trips the breaker to Open.
	FailureThreshold int
	// SuccessThreshold is the number of consecutive successes in HalfOpen
	// that closes the breaker.
	SuccessThreshold int
	// OpenTimeout is the cooldown after opening before a probe is admitted
	// (Open -> HalfOpen).
	OpenTimeout time.Duration
	// HalfOpenMaxRequests is the maximum number of concurrent probe calls
	// admitted while HalfOpen.
	HalfOpenMaxRequests int
}

// Breaker is a single circuit breaker instance. Safe for concurrent use.
type Breaker struct {
	service  string
	settings Settings
	metrics  resilience.Metrics
	now      func() time.Time

	mu               sync.Mutex
	state            State
	consecFailures   int
	consecSuccesses  int
	openedAt         time.Time
	halfOpenInFlight int
	generation       uint64
}

// NewBreaker builds a breaker for one service. metrics may be nil
// (defaults to Noop); now may be nil (defaults to time.Now).
func NewBreaker(service string, s Settings, m resilience.Metrics, now func() time.Time) *Breaker {
	if m == nil {
		m = resilience.NoopMetrics{}
	}
	if now == nil {
		now = time.Now
	}
	return &Breaker{
		service:  service,
		settings: s,
		metrics:  m,
		now:      now,
		state:    StateClosed,
	}
}

// Allow decides whether a call may proceed. On success it returns the
// generation the call is admitted under, which must be passed back to
// Record. On rejection it returns ErrOpen and the caller must NOT invoke
// the upstream or call Record.
func (b *Breaker) Allow() (generation uint64, err error) {
	b.mu.Lock()
	defer b.mu.Unlock()

	switch b.state {
	case StateClosed:
		return b.generation, nil

	case StateOpen:
		// Cooldown not elapsed → stay open, reject.
		if b.now().Before(b.openedAt.Add(b.settings.OpenTimeout)) {
			return 0, ErrOpen
		}
		// Cooldown elapsed → exactly one goroutine performs the
		// transition to HalfOpen (the generation bump means any other
		// goroutine that raced here re-reads state as HalfOpen below on a
		// subsequent call). Admit this first probe.
		b.transition(StateHalfOpen)
		b.halfOpenInFlight = 1
		return b.generation, nil

	case StateHalfOpen:
		// Bounded probes: admit only up to HalfOpenMaxRequests at once.
		if b.halfOpenInFlight >= b.settings.HalfOpenMaxRequests {
			return 0, ErrOpen
		}
		b.halfOpenInFlight++
		return b.generation, nil

	default:
		return 0, ErrOpen
	}
}

// Record feeds a call's outcome back into the breaker. gen must be the
// value returned by the matching Allow. A result whose generation no
// longer matches the current one is ignored — it belongs to a superseded
// state window and must not move the current counters.
func (b *Breaker) Record(gen uint64, failed bool) {
	b.mu.Lock()
	defer b.mu.Unlock()

	if gen != b.generation {
		return
	}

	switch b.state {
	case StateClosed:
		if failed {
			b.consecFailures++
			if b.consecFailures >= b.settings.FailureThreshold {
				b.trip()
			}
		} else {
			b.consecFailures = 0
		}

	case StateHalfOpen:
		// This probe is no longer in flight regardless of outcome.
		if b.halfOpenInFlight > 0 {
			b.halfOpenInFlight--
		}
		if failed {
			// Any probe failure re-opens immediately; recovery is not
			// yet trustworthy.
			b.trip()
			return
		}
		b.consecSuccesses++
		if b.consecSuccesses >= b.settings.SuccessThreshold {
			b.transition(StateClosed)
		}
	}
}

// trip moves the breaker to Open and stamps the time. Caller holds mu.
func (b *Breaker) trip() {
	b.openedAt = b.now()
	b.transition(StateOpen)
}

// transition changes state, resets the per-state counters, bumps the
// generation, and emits a log + metric. Caller holds mu. A no-op when the
// state is unchanged, so redundant transitions do not spam logs or bump
// the generation.
func (b *Breaker) transition(to State) {
	if b.state == to {
		return
	}
	from := b.state
	b.state = to
	b.consecFailures = 0
	b.consecSuccesses = 0
	b.halfOpenInFlight = 0
	b.generation++

	b.metrics.ObserveBreakerTransition(b.service, from.label(), to.label())
	switch to {
	case StateOpen:
		logger.Warn("grpc breaker opened", "service", b.service, "failure_threshold", b.settings.FailureThreshold)
	case StateHalfOpen:
		logger.Info("grpc breaker half-open (probing)", "service", b.service)
	case StateClosed:
		logger.Info("grpc breaker closed (recovered)", "service", b.service)
	}
}
