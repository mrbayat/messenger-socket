package port

import "errors"

// gRPC-shaped error sentinels exposed to the application layer. The
// infrastructure adapter translates google.golang.org/grpc/codes values
// into these so use cases can branch on them without importing grpc.
//
// Wrap-friendly: callers use errors.Is(err, port.ErrGRPCUnavailable).
var (
	// ErrGRPCUnavailable is returned for codes.Unavailable — the peer is
	// down, unreachable, or load-shedding. Typically retriable.
	ErrGRPCUnavailable = errors.New("grpc: service unavailable")

	// ErrGRPCTimeout is returned for codes.DeadlineExceeded — the call
	// did not complete before the configured (or caller-supplied) deadline.
	ErrGRPCTimeout = errors.New("grpc: deadline exceeded")

	// ErrGRPCUnauthenticated is returned for codes.Unauthenticated — the
	// API key was missing, expired, or rejected.
	ErrGRPCUnauthenticated = errors.New("grpc: unauthenticated")

	// ErrGRPCPermissionDenied is returned for codes.PermissionDenied — the
	// principal is authenticated but not authorized for the call.
	ErrGRPCPermissionDenied = errors.New("grpc: permission denied")

	// ErrGRPCNotFound is returned for codes.NotFound — the requested entity
	// does not exist.
	ErrGRPCNotFound = errors.New("grpc: not found")

	// ErrGRPCFailedPrecondition is returned for codes.FailedPrecondition
	// — the entity exists but is not in a state that can accept the
	// operation (e.g. a closed mediasoup transport).
	ErrGRPCFailedPrecondition = errors.New("grpc: failed precondition")

	// ErrGRPCInvalidArgument is returned for codes.InvalidArgument — the
	// caller's payload was malformed.
	ErrGRPCInvalidArgument = errors.New("grpc: invalid argument")

	// ErrGRPCInternal is the catch-all for codes.Internal / Unknown and
	// any other non-categorised failure.
	ErrGRPCInternal = errors.New("grpc: internal")
)
