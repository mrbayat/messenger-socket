package retry

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"socket-gateway-service/internal/infrastructure/grpc/resilience"
)

const testMethod = "/test.Service/Method"

func retryableCodes(cs ...codes.Code) map[codes.Code]struct{} {
	m := make(map[codes.Code]struct{}, len(cs))
	for _, c := range cs {
		m[c] = struct{}{}
	}
	return m
}

// basePolicy returns an enabled policy with tiny, deterministic backoffs
// so the retry loop completes near-instantly. JitterNone keeps the delay
// fixed and predictable.
func basePolicy() Policy {
	return Policy{
		Enabled:        true,
		MaxAttempts:    3,
		InitialBackoff: time.Millisecond,
		MaxBackoff:     2 * time.Millisecond,
		Multiplier:     2,
		Jitter:         JitterNone,
		RetryableCodes: retryableCodes(codes.Unavailable, codes.DeadlineExceeded),
	}
}

// scriptedInvoker returns the i-th error from errs for the i-th call,
// repeating the last element once exhausted. It counts invocations.
type scriptedInvoker struct {
	errs  []error
	calls int
	// lastCtx captures the context of the most recent invocation so tests
	// can assert per-attempt deadline behaviour.
	lastCtx context.Context
}

func (s *scriptedInvoker) invoke(ctx context.Context, _ string, _, _ any, _ *grpc.ClientConn, _ ...grpc.CallOption) error {
	s.lastCtx = ctx
	idx := s.calls
	s.calls++
	if idx >= len(s.errs) {
		idx = len(s.errs) - 1
	}
	return s.errs[idx]
}

func codeErr(c codes.Code) error { return status.Error(c, c.String()) }

func alwaysIdempotent(string) bool { return true }
func neverIdempotent(string) bool  { return false }

func TestRetry_DisabledIsSingleAttempt(t *testing.T) {
	p := basePolicy()
	p.Enabled = false
	inv := &scriptedInvoker{errs: []error{codeErr(codes.Unavailable)}}
	interceptor := New(p, alwaysIdempotent, "svc", resilience.NoopMetrics{})

	err := interceptor(context.Background(), testMethod, nil, nil, nil, inv.invoke)
	assert.Equal(t, codes.Unavailable, status.Code(err), "error returned verbatim")
	assert.Equal(t, 1, inv.calls, "disabled policy makes exactly one attempt")
}

func TestRetry_MaxAttemptsOneIsSingleAttempt(t *testing.T) {
	p := basePolicy()
	p.MaxAttempts = 1
	inv := &scriptedInvoker{errs: []error{codeErr(codes.Unavailable)}}
	interceptor := New(p, alwaysIdempotent, "svc", resilience.NoopMetrics{})

	err := interceptor(context.Background(), testMethod, nil, nil, nil, inv.invoke)
	assert.Error(t, err)
	assert.Equal(t, 1, inv.calls)
}

func TestRetry_SuccessFirstAttempt(t *testing.T) {
	inv := &scriptedInvoker{errs: []error{nil}}
	interceptor := New(basePolicy(), alwaysIdempotent, "svc", resilience.NoopMetrics{})

	err := interceptor(context.Background(), testMethod, nil, nil, nil, inv.invoke)
	assert.NoError(t, err)
	assert.Equal(t, 1, inv.calls)
}

func TestRetry_RetriesThenSucceeds(t *testing.T) {
	m := resilience.NewAtomicMetrics()
	inv := &scriptedInvoker{errs: []error{codeErr(codes.Unavailable), codeErr(codes.Unavailable), nil}}
	interceptor := New(basePolicy(), alwaysIdempotent, "svc", m)

	err := interceptor(context.Background(), testMethod, nil, nil, nil, inv.invoke)
	assert.NoError(t, err)
	assert.Equal(t, 3, inv.calls, "two retries then success")
	assert.Equal(t, int64(2), m.Snapshot().RetryAttempts)
	assert.Equal(t, int64(0), m.Snapshot().RetryExhausted)
}

func TestRetry_ExhaustsAttempts(t *testing.T) {
	m := resilience.NewAtomicMetrics()
	inv := &scriptedInvoker{errs: []error{codeErr(codes.Unavailable)}}
	interceptor := New(basePolicy(), alwaysIdempotent, "svc", m)

	err := interceptor(context.Background(), testMethod, nil, nil, nil, inv.invoke)
	assert.Equal(t, codes.Unavailable, status.Code(err))
	assert.Equal(t, 3, inv.calls, "MaxAttempts total attempts")
	snap := m.Snapshot()
	assert.Equal(t, int64(2), snap.RetryAttempts, "one increment per retry (attempts-1)")
	assert.Equal(t, int64(1), snap.RetryExhausted)
}

func TestRetry_NonRetriableCodeReturnsImmediately(t *testing.T) {
	inv := &scriptedInvoker{errs: []error{codeErr(codes.InvalidArgument)}}
	interceptor := New(basePolicy(), alwaysIdempotent, "svc", resilience.NoopMetrics{})

	err := interceptor(context.Background(), testMethod, nil, nil, nil, inv.invoke)
	assert.Equal(t, codes.InvalidArgument, status.Code(err))
	assert.Equal(t, 1, inv.calls, "non-retriable code is not retried")
}

func TestRetry_IdempotencyGate(t *testing.T) {
	tests := []struct {
		name       string
		idempotent func(string) bool
		code       codes.Code
		wantCalls  int
	}{
		{
			name:       "non-idempotent + DeadlineExceeded is not retried",
			idempotent: neverIdempotent,
			code:       codes.DeadlineExceeded,
			wantCalls:  1,
		},
		{
			name:       "non-idempotent + Unavailable is retried (connection-level)",
			idempotent: neverIdempotent,
			code:       codes.Unavailable,
			wantCalls:  3,
		},
		{
			name:       "idempotent + DeadlineExceeded is retried",
			idempotent: alwaysIdempotent,
			code:       codes.DeadlineExceeded,
			wantCalls:  3,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			inv := &scriptedInvoker{errs: []error{codeErr(tc.code)}}
			interceptor := New(basePolicy(), tc.idempotent, "svc", resilience.NoopMetrics{})
			err := interceptor(context.Background(), testMethod, nil, nil, nil, inv.invoke)
			assert.Error(t, err)
			assert.Equal(t, tc.wantCalls, inv.calls)
		})
	}
}

func TestRetry_CancelledContextStopsBeforeSleep(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel() // already cancelled

	inv := &scriptedInvoker{errs: []error{codeErr(codes.Unavailable)}}
	interceptor := New(basePolicy(), alwaysIdempotent, "svc", resilience.NoopMetrics{})

	err := interceptor(ctx, testMethod, nil, nil, nil, inv.invoke)
	assert.Error(t, err)
	// One attempt runs; the cancelled context short-circuits before a
	// second attempt's backoff sleep.
	assert.Equal(t, 1, inv.calls)
}

func TestRetry_ReturnsVerbatimErrorNotWrapped(t *testing.T) {
	sentinel := status.Error(codes.NotFound, "gone")
	inv := &scriptedInvoker{errs: []error{sentinel}}
	interceptor := New(basePolicy(), alwaysIdempotent, "svc", resilience.NoopMetrics{})

	err := interceptor(context.Background(), testMethod, nil, nil, nil, inv.invoke)
	assert.True(t, errors.Is(err, sentinel), "underlying error returned verbatim")
}

func TestRetry_PerAttemptTimeoutTightensDeadline(t *testing.T) {
	p := basePolicy()
	p.MaxAttempts = 1
	p.PerAttemptTimeout = 50 * time.Millisecond
	inv := &scriptedInvoker{errs: []error{nil}}
	interceptor := New(p, alwaysIdempotent, "svc", resilience.NoopMetrics{})

	err := interceptor(context.Background(), testMethod, nil, nil, nil, inv.invoke)
	require.NoError(t, err)
	require.NotNil(t, inv.lastCtx)
	_, ok := inv.lastCtx.Deadline()
	assert.True(t, ok, "per-attempt timeout must set a deadline on the invoker context")
}

func TestRetry_NoPerAttemptTimeoutPassesCallerContext(t *testing.T) {
	p := basePolicy()
	p.MaxAttempts = 1
	p.PerAttemptTimeout = 0
	inv := &scriptedInvoker{errs: []error{nil}}
	interceptor := New(p, alwaysIdempotent, "svc", resilience.NoopMetrics{})

	err := interceptor(context.Background(), testMethod, nil, nil, nil, inv.invoke)
	require.NoError(t, err)
	_, ok := inv.lastCtx.Deadline()
	assert.False(t, ok, "no per-attempt timeout leaves the (background) context deadline-free")
}

func TestRetry_NilMetricsDefaultsToNoop(t *testing.T) {
	inv := &scriptedInvoker{errs: []error{codeErr(codes.Unavailable)}}
	interceptor := New(basePolicy(), alwaysIdempotent, "svc", nil)
	assert.NotPanics(t, func() {
		_ = interceptor(context.Background(), testMethod, nil, nil, nil, inv.invoke)
	})
}

func TestPolicy_IsRetriableCode(t *testing.T) {
	p := basePolicy()
	assert.True(t, p.isRetriableCode(codes.Unavailable))
	assert.True(t, p.isRetriableCode(codes.DeadlineExceeded))
	assert.False(t, p.isRetriableCode(codes.InvalidArgument))
	assert.False(t, p.isRetriableCode(codes.OK))
}
