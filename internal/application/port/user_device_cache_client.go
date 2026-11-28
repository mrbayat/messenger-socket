package port

import (
	"context"

	"socket-gateway-service/internal/domain/userdevice"
)

// UserDeviceCacheClient is the application-side abstraction over the
// signal-keys-service's UserDeviceService.CacheUserDevices RPC —
// asking the server to refresh its Redis cache of the given user's
// registered devices.
//
// CONTRACT CHOICE: this port deliberately uses CLEAN GO TYPES rather
// than exposing the generated protobuf request/response structs.
// Same convention as UserPresenceClient / UserAccountClient —
// the trivial scalar request/response (one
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
// CURRENT CONSUMERS: userdevicequery (Redis miss → hydrate via
// CacheUserDevices). The DI / config peer key remains
// "user_device_cache"; the gRPC wire name is UserDeviceService.
type UserDeviceCacheClient interface {
	// CacheUserDevices asks the signal-keys-service to refresh its
	// Redis cache of userID's registered devices and returns the
	// hydrated devices directly so callers do not need a follow-up
	// Redis round-trip on cache miss.
	//
	// Returns a non-nil error on transport failure, auth failure,
	// context cancellation, or server-side error. The returned
	// error wraps a port.ErrGRPC* sentinel for status-code
	// classification.
	CacheUserDevices(ctx context.Context, userID string) (cached bool, devices []userdevice.UserDeviceInfo, err error)
}
