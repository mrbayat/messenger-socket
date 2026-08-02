package config

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
)

func validRetryPolicy() RetryPolicyConfig {
	return RetryPolicyConfig{
		Enabled:           true,
		MaxAttempts:       4,
		InitialBackoff:    100 * time.Millisecond,
		MaxBackoff:        2 * time.Second,
		BackoffMultiplier: 2,
		Jitter:            "full",
		PerAttemptTimeout: 0,
		RetryableCodes:    []string{"UNAVAILABLE", "DEADLINE_EXCEEDED"},
	}
}

func validBreakerPolicy() BreakerPolicyConfig {
	return BreakerPolicyConfig{
		Enabled:             true,
		FailureThreshold:    5,
		SuccessThreshold:    2,
		OpenTimeout:         10 * time.Second,
		HalfOpenMaxRequests: 1,
		RequestTimeout:      0,
		TripCodes:           []string{"UNAVAILABLE", "INTERNAL"},
	}
}

func TestRetryPolicyConfig_Validate_Valid(t *testing.T) {
	require.NoError(t, validRetryPolicy().Validate("TEST_RETRY"))
}

func TestRetryPolicyConfig_Validate_Invalid(t *testing.T) {
	tests := []struct {
		name   string
		mutate func(*RetryPolicyConfig)
	}{
		{"max attempts < 1", func(c *RetryPolicyConfig) { c.MaxAttempts = 0 }},
		{"initial backoff <= 0", func(c *RetryPolicyConfig) { c.InitialBackoff = 0 }},
		{"max backoff < initial", func(c *RetryPolicyConfig) { c.MaxBackoff = 50 * time.Millisecond }},
		{"multiplier < 1", func(c *RetryPolicyConfig) { c.BackoffMultiplier = 0.5 }},
		{"invalid jitter", func(c *RetryPolicyConfig) { c.Jitter = "wobble" }},
		{"negative per-attempt timeout", func(c *RetryPolicyConfig) { c.PerAttemptTimeout = -time.Second }},
		{"empty retryable codes", func(c *RetryPolicyConfig) { c.RetryableCodes = nil }},
		{"unknown retryable code", func(c *RetryPolicyConfig) { c.RetryableCodes = []string{"NOPE"} }},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			c := validRetryPolicy()
			tc.mutate(&c)
			err := c.Validate("TEST_RETRY")
			require.Error(t, err)
			assert.ErrorIs(t, err, ErrInvalidValue)
		})
	}
}

func TestRetryPolicyConfig_Validate_AcceptsAllJitters(t *testing.T) {
	for _, j := range []string{"full", "decorrelated", "none"} {
		c := validRetryPolicy()
		c.Jitter = j
		assert.NoErrorf(t, c.Validate("TEST_RETRY"), "jitter %q", j)
	}
}

func TestBreakerPolicyConfig_Validate_Valid(t *testing.T) {
	require.NoError(t, validBreakerPolicy().Validate("TEST_BREAKER"))
}

func TestBreakerPolicyConfig_Validate_Invalid(t *testing.T) {
	tests := []struct {
		name   string
		mutate func(*BreakerPolicyConfig)
	}{
		{"failure threshold < 1", func(c *BreakerPolicyConfig) { c.FailureThreshold = 0 }},
		{"success threshold < 1", func(c *BreakerPolicyConfig) { c.SuccessThreshold = 0 }},
		{"open timeout <= 0", func(c *BreakerPolicyConfig) { c.OpenTimeout = 0 }},
		{"half-open max requests < 1", func(c *BreakerPolicyConfig) { c.HalfOpenMaxRequests = 0 }},
		{"negative request timeout", func(c *BreakerPolicyConfig) { c.RequestTimeout = -time.Second }},
		{"empty trip codes", func(c *BreakerPolicyConfig) { c.TripCodes = nil }},
		{"unknown trip code", func(c *BreakerPolicyConfig) { c.TripCodes = []string{"BOGUS"} }},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			c := validBreakerPolicy()
			tc.mutate(&c)
			err := c.Validate("TEST_BREAKER")
			require.Error(t, err)
			assert.ErrorIs(t, err, ErrInvalidValue)
		})
	}
}

func TestCodeFromName(t *testing.T) {
	tests := []struct {
		name string
		want codes.Code
		ok   bool
	}{
		{"OK", codes.OK, true},
		{"CANCELLED", codes.Canceled, true},
		{"CANCELED", codes.Canceled, true}, // both spellings accepted
		{"UNKNOWN", codes.Unknown, true},
		{"INVALID_ARGUMENT", codes.InvalidArgument, true},
		{"DEADLINE_EXCEEDED", codes.DeadlineExceeded, true},
		{"NOT_FOUND", codes.NotFound, true},
		{"ALREADY_EXISTS", codes.AlreadyExists, true},
		{"PERMISSION_DENIED", codes.PermissionDenied, true},
		{"RESOURCE_EXHAUSTED", codes.ResourceExhausted, true},
		{"FAILED_PRECONDITION", codes.FailedPrecondition, true},
		{"ABORTED", codes.Aborted, true},
		{"OUT_OF_RANGE", codes.OutOfRange, true},
		{"UNIMPLEMENTED", codes.Unimplemented, true},
		{"INTERNAL", codes.Internal, true},
		{"UNAVAILABLE", codes.Unavailable, true},
		{"DATA_LOSS", codes.DataLoss, true},
		{"UNAUTHENTICATED", codes.Unauthenticated, true},
		{"unavailable", codes.OK, false}, // case-sensitive
		{"BOGUS", codes.OK, false},
		{"", codes.OK, false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, ok := CodeFromName(tc.name)
			assert.Equal(t, tc.ok, ok)
			if tc.ok {
				assert.Equal(t, tc.want, got)
			}
		})
	}
}

func TestSplitCSV(t *testing.T) {
	tests := []struct {
		in   string
		want []string
	}{
		{"", []string{}},
		{"   ", []string{}},
		{"A", []string{"A"}},
		{"A,B,C", []string{"A", "B", "C"}},
		{" A , B , C ", []string{"A", "B", "C"}}, // trims whitespace
		{"A,,B", []string{"A", "B"}},             // drops empty elements
		{",A,", []string{"A"}},
	}
	for _, tc := range tests {
		t.Run(tc.in, func(t *testing.T) {
			assert.Equal(t, tc.want, splitCSV(tc.in))
		})
	}
}
