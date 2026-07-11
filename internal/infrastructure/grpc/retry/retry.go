// Package retry provides a reusable client-side gRPC retry
// UnaryClientInterceptor. It is installed per connection by the
// connection manager and sits INSIDE the circuit breaker in the
// interceptor chain, so the breaker observes only the final outcome of a
// fully-retried call — a call that succeeds on its third attempt is one
// success to the breaker, not two failures and a success.
//
// This replaces the previous gRPC service-config retry
// (grpc.WithDefaultServiceConfig). The interceptor form is required to
// deliver what service config cannot: full/decorrelated jitter, a
// per-attempt timeout derived from the caller context, and per-method
// idempotency gating (non-idempotent RPCs are retried only when the
// failure proves the request never reached the server).
//
// RETRIABILITY has two independent gates, both of which must pass:
//   - the observed gRPC status code is in the configured RetryableCodes;
//   - the method is idempotent, OR the code is codes.Unavailable
//     (connection-level — the request almost certainly never landed, so
//     retrying a non-idempotent call cannot double-apply its effect).
//
// All other outcomes (success, non-retriable status, exhausted attempts,
// context cancellation) return the underlying error VERBATIM so the
// caller's MapError sees the true final gRPC status.
package retry

import (
	"context"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"socket-gateway-service/internal/infrastructure/grpc/resilience"
)

// Jitter selects the randomisation strategy applied to each backoff.
type Jitter uint8

const (
	// JitterNone uses the raw exponential backoff (no randomisation).
	JitterNone Jitter = iota
	// JitterFull picks a uniform delay in [0, base] — the AWS
	// "full jitter" recommendation; best at preventing retry storms.
	JitterFull
	// JitterDecorrelated uses min(MaxBackoff, rand[InitialBackoff,
	// prev*3]) — grows faster than full jitter while staying spread out.
	JitterDecorrelated
)

// Policy is the resolved, validated retry configuration for one gRPC
// connection. Construct it from config.RetryPolicyConfig via the manager;
// this package does not read env.
type Policy struct {
	// Enabled turns the interceptor into a passthrough when false.
	Enabled bool
	// MaxAttempts is the TOTAL number of attempts (initial + retries).
	// <= 1 disables retrying (single attempt).
	MaxAttempts int
	// InitialBackoff is the base delay before the first retry.
	InitialBackoff time.Duration
	// MaxBackoff caps any single backoff delay.
	MaxBackoff time.Duration
	// Multiplier grows the base delay each attempt (>= 1).
	Multiplier float64
	// Jitter selects the randomisation strategy.
	Jitter Jitter
	// PerAttemptTimeout bounds each individual attempt. 0 means "derive
	// solely from the caller context" — a slow attempt then consumes the
	// whole remaining budget. When > 0, each attempt is bounded by
	// min(PerAttemptTimeout, remaining caller budget).
	PerAttemptTimeout time.Duration
	// RetryableCodes is the set of gRPC status codes eligible for retry.
	RetryableCodes map[codes.Code]struct{}
}

// isRetriableCode reports whether code is in the policy's retry set.
func (p Policy) isRetriableCode(code codes.Code) bool {
	_, ok := p.RetryableCodes[code]
	return ok
}

// New returns a retry UnaryClientInterceptor bound to p.
//
//   - isIdempotent decides whether a method may be retried on codes other
//     than Unavailable (injected as a func so this package stays free of
//     the gen/* imports the classifier needs — no import cycle).
//   - service is the label attached to emitted metrics.
//   - m is the metrics sink (never nil; pass resilience.NoopMetrics{}).
func New(p Policy, isIdempotent func(fullMethod string) bool, service string, m resilience.Metrics) grpc.UnaryClientInterceptor {
	if m == nil {
		m = resilience.NoopMetrics{}
	}
	return func(
		ctx context.Context,
		method string,
		req, reply any,
		cc *grpc.ClientConn,
		invoker grpc.UnaryInvoker,
		opts ...grpc.CallOption,
	) error {
		// Fast path: retrying disabled — one attempt, error verbatim.
		if !p.Enabled || p.MaxAttempts <= 1 {
			return p.invokeOnce(ctx, method, req, reply, cc, invoker, opts...)
		}

		idempotent := isIdempotent(method)
		var prevBackoff time.Duration

		for attempt := 1; ; attempt++ {
			err := p.invokeOnce(ctx, method, req, reply, cc, invoker, opts...)
			if err == nil {
				return nil
			}

			code := status.Code(err)
			// Gate 1: code must be retriable. Gate 2: the method must be
			// idempotent, or the failure must be connection-level
			// (Unavailable) so a non-idempotent call cannot double-apply.
			retriable := p.isRetriableCode(code) && (idempotent || code == codes.Unavailable)
			if !retriable {
				return err
			}
			if attempt >= p.MaxAttempts {
				m.ObserveRetryExhausted(service, method)
				return err
			}
			// Do not sleep through a cancelled/expired caller context.
			if ctx.Err() != nil {
				return err
			}

			m.IncRetryAttempt(service, method)
			delay := backoff(attempt, p, prevBackoff)
			prevBackoff = delay
			if !sleep(ctx, delay) {
				// Context fired during the wait — return the last real
				// gRPC error so the caller sees a terminal status.
				return err
			}
		}
	}
}

// invokeOnce runs a single attempt, applying the per-attempt timeout when
// configured. The derived context never extends a caller deadline
// (WithTimeout only ever tightens the effective deadline).
func (p Policy) invokeOnce(
	ctx context.Context,
	method string,
	req, reply any,
	cc *grpc.ClientConn,
	invoker grpc.UnaryInvoker,
	opts ...grpc.CallOption,
) error {
	if p.PerAttemptTimeout <= 0 {
		return invoker(ctx, method, req, reply, cc, opts...)
	}
	attemptCtx, cancel := context.WithTimeout(ctx, p.PerAttemptTimeout)
	defer cancel()
	return invoker(attemptCtx, method, req, reply, cc, opts...)
}
