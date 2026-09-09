package config

import (
	"strings"
	"time"

	"github.com/spf13/viper"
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

// resilienceSuffixes are the env-key suffixes shared by the global
// (prefix "GRPC") and every per-service block. Kept in one place so the
// binder, the defaults, and the readers can never drift.
var resilienceSuffixes = []string{
	"_RESILIENCE_RETRY_ENABLED",
	"_RESILIENCE_RETRY_MAX_ATTEMPTS",
	"_RESILIENCE_RETRY_INITIAL_BACKOFF",
	"_RESILIENCE_RETRY_MAX_BACKOFF",
	"_RESILIENCE_RETRY_BACKOFF_MULTIPLIER",
	"_RESILIENCE_RETRY_JITTER",
	"_RESILIENCE_RETRY_PER_ATTEMPT_TIMEOUT",
	"_RESILIENCE_RETRY_RETRYABLE_CODES",
	"_RESILIENCE_BREAKER_ENABLED",
	"_RESILIENCE_BREAKER_FAILURE_THRESHOLD",
	"_RESILIENCE_BREAKER_SUCCESS_THRESHOLD",
	"_RESILIENCE_BREAKER_OPEN_TIMEOUT",
	"_RESILIENCE_BREAKER_HALF_OPEN_MAX_REQUESTS",
	"_RESILIENCE_BREAKER_REQUEST_TIMEOUT",
	"_RESILIENCE_BREAKER_TRIP_CODES",
}

// resiliencePrefixes are the env-key prefixes carrying resilience config:
// "GRPC" for the process-wide defaults, plus one per downstream service
// for optional overrides.
var resiliencePrefixes = []string{
	"GRPC",
	"USER_PRESENCE_GRPC",
	"USER_ACCOUNT_GRPC",
	"MEDIA_GRPC",
	"USER_DEVICE_CACHE_GRPC",
	"DEVICE_EVENT_STORE_GRPC",
	"GROUP_GRPC",
}

// resilienceEnvKeys returns every resilience env var (global + per-service
// overrides) so Load can BindEnv them. Generated rather than listed so
// adding a service or a knob touches exactly one slice above.
func resilienceEnvKeys() []string {
	keys := make([]string, 0, len(resiliencePrefixes)*len(resilienceSuffixes))
	for _, p := range resiliencePrefixes {
		for _, s := range resilienceSuffixes {
			keys = append(keys, p+s)
		}
	}
	return keys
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

// loadResilience reads a service's retry + breaker policy, resolving each
// field from its per-service override key (prefix+"_RESILIENCE_...") and
// falling back to the already-resolved global default when the override
// is unset. Passing the globals in (rather than re-reading GRPC_RESILIENCE
// keys per service) keeps the fallback in one place.
func loadResilience(v *viper.Viper, prefix string, gr RetryPolicyConfig, gb BreakerPolicyConfig) (RetryPolicyConfig, BreakerPolicyConfig) {
	rp := prefix + "_RESILIENCE_RETRY"
	retry := RetryPolicyConfig{
		Enabled:           resolveBool(v, rp+"_ENABLED", gr.Enabled),
		MaxAttempts:       resolveInt(v, rp+"_MAX_ATTEMPTS", gr.MaxAttempts),
		InitialBackoff:    resolveDuration(v, rp+"_INITIAL_BACKOFF", gr.InitialBackoff),
		MaxBackoff:        resolveDuration(v, rp+"_MAX_BACKOFF", gr.MaxBackoff),
		BackoffMultiplier: resolveFloat(v, rp+"_BACKOFF_MULTIPLIER", gr.BackoffMultiplier),
		Jitter:            resolveString(v, rp+"_JITTER", gr.Jitter),
		PerAttemptTimeout: resolveDuration(v, rp+"_PER_ATTEMPT_TIMEOUT", gr.PerAttemptTimeout),
		RetryableCodes:    resolveCSV(v, rp+"_RETRYABLE_CODES", gr.RetryableCodes),
	}

	bp := prefix + "_RESILIENCE_BREAKER"
	breaker := BreakerPolicyConfig{
		Enabled:             resolveBool(v, bp+"_ENABLED", gb.Enabled),
		FailureThreshold:    resolveInt(v, bp+"_FAILURE_THRESHOLD", gb.FailureThreshold),
		SuccessThreshold:    resolveInt(v, bp+"_SUCCESS_THRESHOLD", gb.SuccessThreshold),
		OpenTimeout:         resolveDuration(v, bp+"_OPEN_TIMEOUT", gb.OpenTimeout),
		HalfOpenMaxRequests: resolveInt(v, bp+"_HALF_OPEN_MAX_REQUESTS", gb.HalfOpenMaxRequests),
		RequestTimeout:      resolveDuration(v, bp+"_REQUEST_TIMEOUT", gb.RequestTimeout),
		TripCodes:           resolveCSV(v, bp+"_TRIP_CODES", gb.TripCodes),
	}
	return retry, breaker
}

// loadGlobalResilience reads the process-wide GRPC_RESILIENCE_* defaults.
// These keys carry viper SetDefault values, so every field is always
// populated; per-service loads fall back to the result.
func loadGlobalResilience(v *viper.Viper) (RetryPolicyConfig, BreakerPolicyConfig) {
	retry := RetryPolicyConfig{
		Enabled:           v.GetBool("GRPC_RESILIENCE_RETRY_ENABLED"),
		MaxAttempts:       v.GetInt("GRPC_RESILIENCE_RETRY_MAX_ATTEMPTS"),
		InitialBackoff:    v.GetDuration("GRPC_RESILIENCE_RETRY_INITIAL_BACKOFF"),
		MaxBackoff:        v.GetDuration("GRPC_RESILIENCE_RETRY_MAX_BACKOFF"),
		BackoffMultiplier: v.GetFloat64("GRPC_RESILIENCE_RETRY_BACKOFF_MULTIPLIER"),
		Jitter:            v.GetString("GRPC_RESILIENCE_RETRY_JITTER"),
		PerAttemptTimeout: v.GetDuration("GRPC_RESILIENCE_RETRY_PER_ATTEMPT_TIMEOUT"),
		RetryableCodes:    splitCSV(v.GetString("GRPC_RESILIENCE_RETRY_RETRYABLE_CODES")),
	}
	breaker := BreakerPolicyConfig{
		Enabled:             v.GetBool("GRPC_RESILIENCE_BREAKER_ENABLED"),
		FailureThreshold:    v.GetInt("GRPC_RESILIENCE_BREAKER_FAILURE_THRESHOLD"),
		SuccessThreshold:    v.GetInt("GRPC_RESILIENCE_BREAKER_SUCCESS_THRESHOLD"),
		OpenTimeout:         v.GetDuration("GRPC_RESILIENCE_BREAKER_OPEN_TIMEOUT"),
		HalfOpenMaxRequests: v.GetInt("GRPC_RESILIENCE_BREAKER_HALF_OPEN_MAX_REQUESTS"),
		RequestTimeout:      v.GetDuration("GRPC_RESILIENCE_BREAKER_REQUEST_TIMEOUT"),
		TripCodes:           splitCSV(v.GetString("GRPC_RESILIENCE_BREAKER_TRIP_CODES")),
	}
	return retry, breaker
}

// setResilienceDefaults registers the process-wide GRPC_RESILIENCE_*
// defaults. Per-service override keys deliberately have NO default so an
// unset override means "inherit the global".
func setResilienceDefaults(v *viper.Viper) {
	v.SetDefault("GRPC_RESILIENCE_RETRY_ENABLED", true)
	v.SetDefault("GRPC_RESILIENCE_RETRY_MAX_ATTEMPTS", 4)
	v.SetDefault("GRPC_RESILIENCE_RETRY_INITIAL_BACKOFF", "100ms")
	v.SetDefault("GRPC_RESILIENCE_RETRY_MAX_BACKOFF", "2s")
	v.SetDefault("GRPC_RESILIENCE_RETRY_BACKOFF_MULTIPLIER", 2.0)
	v.SetDefault("GRPC_RESILIENCE_RETRY_JITTER", "full")
	v.SetDefault("GRPC_RESILIENCE_RETRY_PER_ATTEMPT_TIMEOUT", "0s")
	v.SetDefault("GRPC_RESILIENCE_RETRY_RETRYABLE_CODES", "UNAVAILABLE,DEADLINE_EXCEEDED")

	v.SetDefault("GRPC_RESILIENCE_BREAKER_ENABLED", true)
	v.SetDefault("GRPC_RESILIENCE_BREAKER_FAILURE_THRESHOLD", 5)
	v.SetDefault("GRPC_RESILIENCE_BREAKER_SUCCESS_THRESHOLD", 2)
	v.SetDefault("GRPC_RESILIENCE_BREAKER_OPEN_TIMEOUT", "10s")
	v.SetDefault("GRPC_RESILIENCE_BREAKER_HALF_OPEN_MAX_REQUESTS", 1)
	v.SetDefault("GRPC_RESILIENCE_BREAKER_REQUEST_TIMEOUT", "0s")
	v.SetDefault("GRPC_RESILIENCE_BREAKER_TRIP_CODES", "UNAVAILABLE,DEADLINE_EXCEEDED,INTERNAL,UNKNOWN,DATA_LOSS,RESOURCE_EXHAUSTED")
}

// --- resolution helpers: use the per-service key only when explicitly set,
// otherwise return the resolved global fallback. Viper cannot chain
// key→key fallbacks, so this is done in code. ---

func resolveBool(v *viper.Viper, key string, fallback bool) bool {
	if v.IsSet(key) {
		return v.GetBool(key)
	}
	return fallback
}

func resolveInt(v *viper.Viper, key string, fallback int) int {
	if v.IsSet(key) {
		return v.GetInt(key)
	}
	return fallback
}

func resolveFloat(v *viper.Viper, key string, fallback float64) float64 {
	if v.IsSet(key) {
		return v.GetFloat64(key)
	}
	return fallback
}

func resolveString(v *viper.Viper, key string, fallback string) string {
	if v.IsSet(key) {
		return v.GetString(key)
	}
	return fallback
}

func resolveDuration(v *viper.Viper, key string, fallback time.Duration) time.Duration {
	if v.IsSet(key) {
		return v.GetDuration(key)
	}
	return fallback
}

func resolveCSV(v *viper.Viper, key string, fallback []string) []string {
	if v.IsSet(key) {
		return splitCSV(v.GetString(key))
	}
	return fallback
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
