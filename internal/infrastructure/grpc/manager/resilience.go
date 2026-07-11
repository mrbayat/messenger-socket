package manager

import (
	"google.golang.org/grpc/codes"

	"socket-gateway-service/internal/infrastructure/config"
	"socket-gateway-service/internal/infrastructure/grpc/breaker"
	"socket-gateway-service/internal/infrastructure/grpc/retry"
)

// toRetryPolicy converts the validated env-driven RetryPolicyConfig into
// the retry package's runtime Policy. Config.Validate has already checked
// the code names and jitter value, so unknown entries are simply skipped
// here rather than re-erroring.
func toRetryPolicy(c config.RetryPolicyConfig) retry.Policy {
	return retry.Policy{
		Enabled:           c.Enabled,
		MaxAttempts:       c.MaxAttempts,
		InitialBackoff:    c.InitialBackoff,
		MaxBackoff:        c.MaxBackoff,
		Multiplier:        c.BackoffMultiplier,
		Jitter:            toJitter(c.Jitter),
		PerAttemptTimeout: c.PerAttemptTimeout,
		RetryableCodes:    toCodeSet(c.RetryableCodes),
	}
}

// toBreakerConfig converts the validated env-driven BreakerPolicyConfig
// into the breaker package's runtime Config.
func toBreakerConfig(c config.BreakerPolicyConfig) breaker.Config {
	return breaker.Config{
		Enabled: c.Enabled,
		Settings: breaker.Settings{
			FailureThreshold:    c.FailureThreshold,
			SuccessThreshold:    c.SuccessThreshold,
			OpenTimeout:         c.OpenTimeout,
			HalfOpenMaxRequests: c.HalfOpenMaxRequests,
		},
		RequestTimeout: c.RequestTimeout,
		TripCodes:      toCodeSet(c.TripCodes),
	}
}

// toJitter maps the config jitter string to the retry enum. The default
// arm is JitterNone; config.Validate rejects unrecognised values before
// this runs.
func toJitter(s string) retry.Jitter {
	switch s {
	case "full":
		return retry.JitterFull
	case "decorrelated":
		return retry.JitterDecorrelated
	default:
		return retry.JitterNone
	}
}

// toCodeSet turns UPPER_SNAKE gRPC code names into a lookup set. Names are
// pre-validated by config; any that fail to resolve are skipped.
func toCodeSet(names []string) map[codes.Code]struct{} {
	set := make(map[codes.Code]struct{}, len(names))
	for _, n := range names {
		if code, ok := config.CodeFromName(n); ok {
			set[code] = struct{}{}
		}
	}
	return set
}
