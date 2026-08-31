// Package grpcinfra contains shared helpers for the gRPC client layer
// — currently the gRPC-status-code → port-error translation.
package grpcinfra

import (
	"context"
	"errors"
	"fmt"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"socket-gateway-service/internal/application/port"
)

// MapError translates a gRPC error into one of the port-level error
// sentinels application code can branch on. The original error is
// wrapped so callers retain status details for diagnostics.
//
// Returns nil when err is nil. Non-status errors (e.g. context
// cancellations from the caller side) pass through unchanged so they
// remain matchable with errors.Is(err, context.Canceled).
func MapError(err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		// Caller-side cancellation; keep original sentinel matchable.
		// We still tag deadline exceeded with the port sentinel for
		// uniform retry-decision logic.
		if errors.Is(err, context.DeadlineExceeded) {
			return fmt.Errorf("%w: %v", port.ErrGRPCTimeout, err)
		}
		return err
	}
	st, ok := status.FromError(err)
	if !ok {
		return fmt.Errorf("%w: %v", port.ErrGRPCInternal, err)
	}
	switch st.Code() {
	case codes.OK:
		return nil
	case codes.Unavailable:
		return fmt.Errorf("%w: %s", port.ErrGRPCUnavailable, st.Message())
	case codes.DeadlineExceeded:
		return fmt.Errorf("%w: %s", port.ErrGRPCTimeout, st.Message())
	case codes.Unauthenticated:
		return fmt.Errorf("%w: %s", port.ErrGRPCUnauthenticated, st.Message())
	case codes.PermissionDenied:
		return fmt.Errorf("%w: %s", port.ErrGRPCPermissionDenied, st.Message())
	case codes.NotFound:
		return fmt.Errorf("%w: %s", port.ErrGRPCNotFound, st.Message())
	case codes.FailedPrecondition:
		return fmt.Errorf("%w: %s", port.ErrGRPCFailedPrecondition, st.Message())
	case codes.InvalidArgument:
		return fmt.Errorf("%w: %s", port.ErrGRPCInvalidArgument, st.Message())
	default:
		return fmt.Errorf("%w: %s: %s", port.ErrGRPCInternal, st.Code(), st.Message())
	}
}
