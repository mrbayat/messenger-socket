// Package retry is the SINGLE SOURCE OF TRUTH for the gateway's
// gRPC client retry behaviour.
//
// One policy applies to every outbound gRPC connection the gateway
// owns — the policy is wired into grpc.WithDefaultServiceConfig at
// dial time by the connection manager, so every per-service
// connection inherits it transparently. Individual client packages
// do NOT call retry primitives themselves; the call path is
// unchanged from their perspective, but transient
// transport-level failures (UNAVAILABLE / DEADLINE_EXCEEDED) are
// retried by the grpc-go runtime according to the policy here.
//
// LAYER CHOICE: gRPC service-config retry (built into grpc-go
// since v1.13) is the right layer. Alternative layers and why
// they're rejected:
//
//   - Application-level retry (a for-loop at every call site):
//     wrong layer. Per-call-site duplication; impossible to
//     guarantee uniform behaviour; bypasses the connection-level
//     state machinery (subchannel pick, deadline propagation).
//
//   - Per-client retry interceptors: redundant when service-config
//     retry is available. The interceptor approach is for older
//     grpc-go versions; the project's v1.75.0 supports service
//     config natively.
//
// POLICY CHOICE: retry ONLY codes.Unavailable and
// codes.DeadlineExceeded. Explicitly NOT retryable:
//
//   - codes.Unauthenticated / codes.PermissionDenied: auth won't
//     succeed by retrying; retries would amplify load on the
//     auth path during real outages.
//
//   - codes.InvalidArgument / codes.NotFound / codes.AlreadyExists
//     / codes.FailedPrecondition: deterministic; retry produces
//     the same result.
//
//   - codes.Internal / codes.Unknown: ambiguous; retrying may
//     compound damage on the server side.
//
//   - codes.Canceled: caller intent; respect it.
//
// DEADLINE INTERACTION: per-client withTimeout helpers continue to
// apply a default deadline when the caller has none. Retries
// happen WITHIN that deadline budget; once the deadline elapses,
// the call returns regardless of retry-attempts-remaining. This is
// the right interaction — a slow caller's deadline naturally caps
// retry-induced amplification.
//
// PER-SERVICE OVERRIDES: not exposed today. If a single service
// genuinely needs different retry tuning (e.g., the media service
// tolerates fewer retries because its calls are latency-sensitive),
// extend by accepting a Policy override at the dial site. Until
// then, one policy. Premature parameterisation is the trap.
package retry

import (
	"encoding/json"
	"fmt"
	"strconv"
	"time"

	"google.golang.org/grpc/codes"
)

// Policy describes the retry behaviour applied to every gRPC call
// on a connection. Consumed by ServiceConfigJSON to produce the
// grpc.WithDefaultServiceConfig payload.
type Policy struct {
	// MaxAttempts is the total number of attempts (initial + retries).
	// grpc-go bounds this at 5; setting higher is silently clamped.
	MaxAttempts uint32

	// InitialBackoff is the delay before the first retry.
	InitialBackoff time.Duration

	// MaxBackoff caps the delay between successive retries.
	// grpc-go applies jitter on top of the computed value.
	MaxBackoff time.Duration

	// BackoffMultiplier multiplies the previous delay to produce the
	// next one (e.g., 2.0 doubles each backoff). Exponential.
	BackoffMultiplier float64

	// RetryableStatusCodes is the whitelist of gRPC codes that
	// trigger a retry. ALL other codes (success or non-retryable
	// error) return immediately.
	RetryableStatusCodes []codes.Code
}

// Default is the project-wide gRPC retry policy. Safe values for
// internal-service calls behind a load balancer or service mesh.
//
//   - 4 attempts (1 initial + 3 retries): bounded enough that a
//     persistently-failing upstream surfaces quickly; large enough
//     to absorb the typical transient blip (one node restart, one
//     network glitch).
//
//   - 100ms initial backoff, 2x multiplier, 2s cap: under the
//     project's typical 5s per-call deadline; worst-case sum of
//     backoffs (100ms + 200ms + 400ms = 700ms) leaves ample
//     budget for the actual attempts.
//
//   - Retryable: Unavailable + DeadlineExceeded. The conservative
//     two-code whitelist is the safe default; everything else
//     (auth failures, validation failures, internal errors)
//     surfaces to the caller immediately.
var Default = Policy{
	MaxAttempts:       4,
	InitialBackoff:    100 * time.Millisecond,
	MaxBackoff:        2 * time.Second,
	BackoffMultiplier: 2.0,
	RetryableStatusCodes: []codes.Code{
		codes.Unavailable,
		codes.DeadlineExceeded,
	},
}

// ServiceConfigJSON renders the policy into the gRPC service-config
// JSON string that grpc.WithDefaultServiceConfig accepts. The
// methodConfig's name selector `[{}]` applies the retry policy to
// every method on every service the connection talks to — which is
// what we want, since each per-service ConnectionManager entry
// talks to exactly one service.
//
// Wire format reference:
//
//	https://github.com/grpc/grpc-proto/blob/master/grpc/service_config/service_config.proto
func (p Policy) ServiceConfigJSON() (string, error) {
	if p.MaxAttempts < 1 {
		return "", fmt.Errorf("retry: MaxAttempts must be >= 1 (got %d)", p.MaxAttempts)
	}
	if p.InitialBackoff <= 0 {
		return "", fmt.Errorf("retry: InitialBackoff must be > 0 (got %s)", p.InitialBackoff)
	}
	if p.MaxBackoff < p.InitialBackoff {
		return "", fmt.Errorf("retry: MaxBackoff (%s) must be >= InitialBackoff (%s)", p.MaxBackoff, p.InitialBackoff)
	}
	if p.BackoffMultiplier < 1 {
		return "", fmt.Errorf("retry: BackoffMultiplier must be >= 1 (got %g)", p.BackoffMultiplier)
	}
	if len(p.RetryableStatusCodes) == 0 {
		// An empty whitelist would mean "retry nothing" — the
		// caller almost certainly meant to set Default, not an
		// empty Policy literal. Surface as an error so a
		// programmer-error misuse fails at startup, not silently
		// at runtime.
		return "", fmt.Errorf("retry: RetryableStatusCodes must be non-empty")
	}

	type retryPolicyDoc struct {
		MaxAttempts          uint32   `json:"maxAttempts"`
		InitialBackoff       string   `json:"initialBackoff"`
		MaxBackoff           string   `json:"maxBackoff"`
		BackoffMultiplier    float64  `json:"backoffMultiplier"`
		RetryableStatusCodes []string `json:"retryableStatusCodes"`
	}
	type methodConfigDoc struct {
		Name        []map[string]string `json:"name"`
		RetryPolicy retryPolicyDoc      `json:"retryPolicy"`
	}
	type serviceConfigDoc struct {
		MethodConfig []methodConfigDoc `json:"methodConfig"`
	}

	codeNames := make([]string, len(p.RetryableStatusCodes))
	for i, c := range p.RetryableStatusCodes {
		// gRPC service config expects the UPPER_SNAKE_CASE name
		// from google.rpc.Code (e.g., "UNAVAILABLE",
		// "DEADLINE_EXCEEDED"). codes.Code.String() returns
		// lowercase ("Unavailable") so we map explicitly.
		name, ok := codeName(c)
		if !ok {
			return "", fmt.Errorf("retry: unknown codes.Code %d", c)
		}
		codeNames[i] = name
	}

	doc := serviceConfigDoc{
		MethodConfig: []methodConfigDoc{{
			// Empty-object name selector matches every method on
			// every service. Per-method overrides go here as
			// additional methodConfig entries if needed later.
			Name: []map[string]string{{}},
			RetryPolicy: retryPolicyDoc{
				MaxAttempts:          p.MaxAttempts,
				InitialBackoff:       durationToSecondsString(p.InitialBackoff),
				MaxBackoff:           durationToSecondsString(p.MaxBackoff),
				BackoffMultiplier:    p.BackoffMultiplier,
				RetryableStatusCodes: codeNames,
			},
		}},
	}

	bytes, err := json.Marshal(doc)
	if err != nil {
		// json.Marshal on a struct-of-primitives is essentially
		// infallible; surfacing the error keeps the helper's
		// contract honest.
		return "", fmt.Errorf("retry: marshal service config: %w", err)
	}
	return string(bytes), nil
}

// codeName maps codes.Code to the UPPER_SNAKE_CASE name that
// gRPC service-config retryableStatusCodes expects. Explicit
// switch (not reflection-on-codes.Code.String()) so that future
// renamings in the codes package don't silently break the JSON
// contract.
func codeName(c codes.Code) (string, bool) {
	switch c {
	case codes.OK:
		return "OK", true
	case codes.Canceled:
		return "CANCELLED", true
	case codes.Unknown:
		return "UNKNOWN", true
	case codes.InvalidArgument:
		return "INVALID_ARGUMENT", true
	case codes.DeadlineExceeded:
		return "DEADLINE_EXCEEDED", true
	case codes.NotFound:
		return "NOT_FOUND", true
	case codes.AlreadyExists:
		return "ALREADY_EXISTS", true
	case codes.PermissionDenied:
		return "PERMISSION_DENIED", true
	case codes.ResourceExhausted:
		return "RESOURCE_EXHAUSTED", true
	case codes.FailedPrecondition:
		return "FAILED_PRECONDITION", true
	case codes.Aborted:
		return "ABORTED", true
	case codes.OutOfRange:
		return "OUT_OF_RANGE", true
	case codes.Unimplemented:
		return "UNIMPLEMENTED", true
	case codes.Internal:
		return "INTERNAL", true
	case codes.Unavailable:
		return "UNAVAILABLE", true
	case codes.DataLoss:
		return "DATA_LOSS", true
	case codes.Unauthenticated:
		return "UNAUTHENTICATED", true
	}
	return "", false
}

// durationToSecondsString renders a time.Duration as the
// fractional-seconds string the gRPC service-config wire format
// expects (e.g., "0.1s", "2s"). The grpc-go parser is strict —
// "100ms" is NOT accepted; "0.1s" is.
func durationToSecondsString(d time.Duration) string {
	seconds := d.Seconds()
	return strconv.FormatFloat(seconds, 'f', -1, 64) + "s"
}
