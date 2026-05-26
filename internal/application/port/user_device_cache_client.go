package port

import "context"

// UserDeviceCacheClient is the application-side abstraction over the
// signal-keys-service's UserDeviceCacheService. One method today —
// CacheUserDevices — asking the server to refresh its Redis cache of
// the given user's registered devices.
//
// CONTRACT CHOICE: this port deliberately uses CLEAN GO TYPES rather
// than exposing the generated protobuf request/response structs.
// Same convention as UserPresenceClient / UserAccountClient /
// UserGroupsClient — the trivial scalar request/response (one
// userId in, one bool out) fits the lightweight-domain-typed
// wrapping that the rest of the project favours. Media is the
// exception (it exposes mediapb.* directly because of opaque-JSON
// payload complexity); this is not media-shaped.
//
// All methods are context-aware: the caller's deadline /
// cancellation propagates. The infrastructure adapter also applies
// a per-service default timeout from config so callers without
// their own deadline still get one.
//
// Errors from gRPC are translated through grpcinfra.MapError in
// the adapter so the application layer never sees
// google.golang.org/grpc/* types — caller-side `errors.Is` against
// port.ErrGRPCTimeout / ErrGRPCUnavailable / ErrGRPCUnauthenticated
// / etc. works without an infrastructure import.
//
// CURRENT CONSUMERS: none. This port is wired through DI so a
// future feature handler can inject it; today no application
// service or handler calls CacheUserDevices. The infrastructure
// is in place; consumers come in a later phase.
type UserDeviceCacheClient interface {
	// CacheUserDevices asks the signal-keys-service to refresh its
	// Redis cache of userID's registered devices. Returns true when
	// at least one device was cached server-side; false when the
	// user has no devices.
	//
	// Returns a non-nil error on transport failure, auth failure,
	// context cancellation, or server-side error. The returned
	// error wraps a port.ErrGRPC* sentinel for status-code
	// classification.
	CacheUserDevices(ctx context.Context, userID string) (cached bool, err error)
}
