package port

import (
	"context"

	"socket-gateway-service/internal/domain/group"
)

// GroupInternalClient is the application-side abstraction over
// group-service's GroupInternalService (s2s, x-api-key, no membership
// gate). Methods take and return plain types so use cases never
// import the generated protobuf package — that translation is the
// infrastructure adapter's job.
//
// All methods are context-aware: the caller's deadline / cancellation
// propagates to the gRPC call. The infrastructure layer also applies a
// per-service default timeout from config so callers without their own
// deadline still get one.
type GroupInternalClient interface {
	// GetGroupMembers returns the active member user IDs for one group
	// (no membership check). Used by GroupInfoService.GetGroupMemberIDs
	// on a cache miss.
	GetGroupMembers(ctx context.Context, groupID string) ([]string, error)

	// ListUserGroups returns all user_groups rows for one user (active
	// and inactive). Empty slice (never nil) when the user has none.
	ListUserGroups(ctx context.Context, userID string) ([]group.UserGroup, error)

	// GetUserGroupsVersion returns the user's groups version string
	// (canonical TimeUUID, or "-" when Cassandra has no row). Used by
	// GroupInfoService.GetUserGroupsVersion on a cache miss.
	GetUserGroupsVersion(ctx context.Context, userID string) (string, error)
}
