package config

import (
	"strings"
	"time"

	"google.golang.org/grpc/codes"
)

// RetryPolicyConfig is the env-driven retry configuration for one gRPC
// service. It is pure data: the manager converts it into the retry
// package's runtime Policy. Every field is resolved from a global default
// (GRPC_RESILIENCE_RETRY_*) unless the service overrides it with its own
// <PREFIX>_RESILIENCE_RETRY_* key.
type RetryPolicyConfig struct {
	Enabled           bool
	MaxAttempts       int
	InitialBackoff    time.Duration
	MaxBackoff        time.Duration
	BackoffMultiplier float64
	Jitter            string // "full" | "decorrelated" | "none"
	PerAttemptTimeout time.Duration
	RetryableCodes    []string // UPPER_SNAKE gRPC code names
}

// BreakerPolicyConfig is the env-driven circuit-breaker configuration for
// one gRPC service. Pure data; the manager converts it into the breaker
// package's runtime Config.
type BreakerPolicyConfig struct {
	Enabled             bool
	FailureThreshold    int
	SuccessThreshold    int
	OpenTimeout         time.Duration
	HalfOpenMaxRequests int
	RequestTimeout      time.Duration
	TripCodes           []string // UPPER_SNAKE gRPC code names
}

// validJitters is the accepted set for RetryPolicyConfig.Jitter.
var validJitters = map[string]struct{}{
	"full": {}, "decorrelated": {}, "none": {},
}

// Validate checks a resolved retry policy. prefix names the offending env
// var group (e.g. "MEDIA_GRPC_RESILIENCE_RETRY") for actionable errors.
func (c RetryPolicyConfig) Validate(prefix string) error {
	if c.MaxAttempts < 1 {
		return invalidValue(prefix+"_MAX_ATTEMPTS", "must be >= 1")
	}
	if c.InitialBackoff <= 0 {
		return invalidValue(prefix+"_INITIAL_BACKOFF", "must be > 0")
	}
	if c.MaxBackoff < c.InitialBackoff {
		return invalidValue(prefix+"_MAX_BACKOFF", "must be >= "+prefix+"_INITIAL_BACKOFF")
	}
	if c.BackoffMultiplier < 1 {
		return invalidValue(prefix+"_BACKOFF_MULTIPLIER", "must be >= 1")
	}
	if _, ok := validJitters[c.Jitter]; !ok {
		return invalidValue(prefix+"_JITTER", "must be one of full|decorrelated|none")
	}
	if c.PerAttemptTimeout < 0 {
		return invalidValue(prefix+"_PER_ATTEMPT_TIMEOUT", "must be >= 0")
	}
	if len(c.RetryableCodes) == 0 {
		return invalidValue(prefix+"_RETRYABLE_CODES", "must list at least one gRPC code")
	}
	for _, name := range c.RetryableCodes {
		if _, ok := CodeFromName(name); !ok {
			return invalidValue(prefix+"_RETRYABLE_CODES", "unknown gRPC code "+name)
		}
	}
	return nil
}

// Validate checks a resolved breaker policy.
func (c BreakerPolicyConfig) Validate(prefix string) error {
	if c.FailureThreshold < 1 {
		return invalidValue(prefix+"_FAILURE_THRESHOLD", "must be >= 1")
	}
	if c.SuccessThreshold < 1 {
		return invalidValue(prefix+"_SUCCESS_THRESHOLD", "must be >= 1")
	}
	if c.OpenTimeout <= 0 {
		return invalidValue(prefix+"_OPEN_TIMEOUT", "must be > 0")
	}
	if c.HalfOpenMaxRequests < 1 {
		return invalidValue(prefix+"_HALF_OPEN_MAX_REQUESTS", "must be >= 1")
	}
	if c.RequestTimeout < 0 {
		return invalidValue(prefix+"_REQUEST_TIMEOUT", "must be >= 0")
	}
	if len(c.TripCodes) == 0 {
		return invalidValue(prefix+"_TRIP_CODES", "must list at least one gRPC code")
	}
	for _, name := range c.TripCodes {
		if _, ok := CodeFromName(name); !ok {
			return invalidValue(prefix+"_TRIP_CODES", "unknown gRPC code "+name)
		}
	}
	return nil
}

// splitCSV splits a comma-separated env value into trimmed, non-empty
// elements. Viper's GetStringSlice splits on whitespace (not commas) for
// scalar string values, so code lists are parsed explicitly here.
func splitCSV(s string) []string {
	parts := strings.Split(s, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		if p = strings.TrimSpace(p); p != "" {
			out = append(out, p)
		}
	}
	return out
}

// CodeFromName maps an UPPER_SNAKE_CASE google.rpc.Code name (as used in
// the *_CODES env vars) to a codes.Code. An explicit switch — not
// reflection on codes.Code.String() — so a rename in the codes package
// surfaces as a compile break rather than a silent config failure.
func CodeFromName(name string) (codes.Code, bool) {
	switch name {
	case "OK":
		return codes.OK, true
	case "CANCELLED", "CANCELED":
		return codes.Canceled, true
	case "UNKNOWN":
		return codes.Unknown, true
	case "INVALID_ARGUMENT":
		return codes.InvalidArgument, true
	case "DEADLINE_EXCEEDED":
		return codes.DeadlineExceeded, true
	case "NOT_FOUND":
		return codes.NotFound, true
	case "ALREADY_EXISTS":
		return codes.AlreadyExists, true
	case "PERMISSION_DENIED":
		return codes.PermissionDenied, true
	case "RESOURCE_EXHAUSTED":
		return codes.ResourceExhausted, true
	case "FAILED_PRECONDITION":
		return codes.FailedPrecondition, true
	case "ABORTED":
		return codes.Aborted, true
	case "OUT_OF_RANGE":
		return codes.OutOfRange, true
	case "UNIMPLEMENTED":
		return codes.Unimplemented, true
	case "INTERNAL":
		return codes.Internal, true
	case "UNAVAILABLE":
		return codes.Unavailable, true
	case "DATA_LOSS":
		return codes.DataLoss, true
	case "UNAUTHENTICATED":
		return codes.Unauthenticated, true
	}
	return codes.OK, false
}
