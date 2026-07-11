package breaker

import (
	"context"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"socket-gateway-service/internal/infrastructure/grpc/resilience"
)

// Config is the resolved breaker configuration for one connection,
// including the per-call request timeout and the set of gRPC codes that
// count as failures. Built from config.BreakerPolicyConfig in the
// manager.
type Config struct {
	// Enabled turns the interceptor into a passthrough when false.
	Enabled bool
	// Settings holds the state-machine thresholds and timeouts.
	Settings Settings
	// RequestTimeout bounds each admitted call. 0 means "rely on the
	// caller / client withTimeout deadline" — added so a hung upstream
	// cannot pin a half-open probe open indefinitely, per spec, without
	// forcing a redundant timeout layer by default.
	RequestTimeout time.Duration
	// TripCodes is the set of gRPC status codes treated as breaker
	// failures. Business rejections (InvalidArgument, NotFound, ...) are
	// deliberately excluded — the upstream is healthy, it just said no.
	TripCodes map[codes.Code]struct{}
}

// New returns a circuit-breaker UnaryClientInterceptor for one service.
// It closes over a single *Breaker, so installing it once per connection
// yields one breaker per downstream service (per-dependency isolation).
// metrics may be nil (defaults to Noop).
func New(service string, cfg Config, m resilience.Metrics) grpc.UnaryClientInterceptor {
	if m == nil {
		m = resilience.NoopMetrics{}
	}
	b := NewBreaker(service, cfg.Settings, m, nil)

	return func(
		ctx context.Context,
		method string,
		req, reply any,
		cc *grpc.ClientConn,
		invoker grpc.UnaryInvoker,
		opts ...grpc.CallOption,
	) error {
		if !cfg.Enabled {
			return invoker(ctx, method, req, reply, cc, opts...)
		}

		gen, err := b.Allow()
		if err != nil {
			// Open (or probe-saturated half-open): fast-fail before the
			// upstream is touched. Unavailable is the correct transient
			// "try later" signal, and because retry sits INSIDE the
			// breaker this status is never fed back into a retry loop.
			m.IncBreakerShortCircuit(service)
			return status.Errorf(codes.Unavailable, "circuit breaker open: %s", service)
		}

		callCtx := ctx
		if cfg.RequestTimeout > 0 {
			var cancel context.CancelFunc
			callCtx, cancel = context.WithTimeout(ctx, cfg.RequestTimeout)
			defer cancel()
		}
		callErr := invoker(callCtx, method, req, reply, cc, opts...)
		b.Record(gen, cfg.isFailure(callErr))
		return callErr
	}
}

// isFailure reports whether err counts against the breaker. nil is a
// success; otherwise the call fails the breaker only when its gRPC status
// code is in TripCodes.
func (c Config) isFailure(err error) bool {
	if err == nil {
		return false
	}
	_, ok := c.TripCodes[status.Code(err)]
	return ok
}
