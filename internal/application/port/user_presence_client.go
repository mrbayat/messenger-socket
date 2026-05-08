package port

import (
	"context"

	"github.com/matfa/api-gateway-websocket/internal/domain/presence"
)

// UserPresenceClient is the application-side abstraction over the
// user-presence gRPC service. Methods take and return domain types so
// use cases never import the generated protobuf package — that
// translation is the infrastructure adapter's job.
//
// All methods are context-aware: the caller's deadline / cancellation
// propagates to the gRPC call. The infrastructure layer also applies a
// per-service default timeout from config so callers without their own
// deadline still get one.
type UserPresenceClient interface {
	DeviceOnline(ctx context.Context, req presence.DeviceOnlineRequest) (presence.DeviceOnlineResponse, error)
	DeviceHeartbeat(ctx context.Context, req presence.DeviceHeartbeatRequest) (presence.DeviceHeartbeatResponse, error)
	DeviceOffline(ctx context.Context, req presence.DeviceOfflineRequest) (presence.DeviceOfflineResponse, error)
	IsUserOnline(ctx context.Context, req presence.IsUserOnlineRequest) (presence.IsUserOnlineResponse, error)
}
