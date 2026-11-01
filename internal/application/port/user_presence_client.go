package port

import (
	"context"

	"socket-gateway-service/internal/domain/presence"
)

// UserPresenceClient is the application-side abstraction over the
// user-presence gRPC service. Methods take and return domain types so
// use cases never import the generated protobuf package — that
// translation is the infrastructure adapter's job.
//
// DeviceOnline / DeviceHeartbeat / DeviceOffline were moved to NATS;
// this port retains read-side RPCs only.
//
// All methods are context-aware: the caller's deadline / cancellation
// propagates to the gRPC call. The infrastructure layer also applies a
// per-service default timeout from config so callers without their own
// deadline still get one.
type UserPresenceClient interface {
	IsUserOnline(ctx context.Context, req presence.IsUserOnlineRequest) (presence.IsUserOnlineResponse, error)

	// AreUsersOnline checks online status for multiple users via the
	// upstream AreUsersOnline batch RPC. The returned map is keyed by
	// userID. Empty userIDs returns an empty non-nil map with no I/O.
	AreUsersOnline(ctx context.Context, userIDs []string) (map[string]presence.IsUserOnlineResponse, error)
}
