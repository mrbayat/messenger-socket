package port

import (
	"context"

	"socket-gateway-service/internal/domain/group"
)

// GroupInternalClient is the application-side abstraction over
// group-service's GroupInternalService (s2s, x-api-key, no membership
// gate). Methods take and return domain types so use cases never
// import the generated protobuf package — that translation is the
// infrastructure adapter's job.
//
// All methods are context-aware: the caller's deadline / cancellation
// propagates to the gRPC call. The infrastructure layer also applies a
// per-service default timeout from config so callers without their own
// deadline still get one.
type GroupInternalClient interface {
	// GetGroupConfig returns groups + group_settings for one group
	// (no membership check). Used by GroupInfoService (cache-first).
	GetGroupConfig(ctx context.Context, groupID string) (group.Group, error)

	// GetGroupMembers returns the full active roster for one group
	// (no membership check). Used by GroupInfoService.GetGroupMemberIDs
	// on a cache miss.
	GetGroupMembers(ctx context.Context, groupID string) (group.MemberList, error)

	// ListUserActiveGroups returns active, non-deleted group ids for
	// one user (s2s; no membership gate beyond the userId lookup).
	// Order matches upstream: groups.updated_at ASC, then id ASC.
	// Empty slice (never nil) when the user has no active groups.
	ListUserActiveGroups(ctx context.Context, userID string) ([]string, error)
}
