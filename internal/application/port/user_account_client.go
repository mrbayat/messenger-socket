package port

import (
	"context"

	"socket-gateway-service/internal/domain/account"
)

// UserAccountClient is the application-side abstraction over the
// user-account gRPC service. Methods take and return domain types so
// use cases never import the generated protobuf package — that
// translation is the infrastructure adapter's job.
//
// All methods are context-aware: the caller's deadline / cancellation
// propagates to the gRPC call. The infrastructure layer also applies a
// per-service default timeout from config so callers without their own
// deadline still get one.
type UserAccountClient interface {
	GetUserPrivacySettings(ctx context.Context, userID string) (account.UserPrivacySettings, error)
	GetUserNotificationSettings(ctx context.Context, userID string) (account.UserNotificationSettings, error)

	// GetUsersPrivacySettings fetches privacy settings for multiple
	// users via the upstream GetUsersPrivacySettings batch RPC. The
	// returned map is keyed by userID. Empty userIDs returns an empty
	// non-nil map with no I/O.
	GetUsersPrivacySettings(ctx context.Context, userIDs []string) (map[string]account.UserPrivacySettings, error)
}
