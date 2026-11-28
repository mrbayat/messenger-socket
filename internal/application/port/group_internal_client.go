package port

import "context"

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

	// ListUserActiveGroups returns active, non-deleted group ids for
	// one user (s2s; no membership gate beyond the userId lookup).
	// Empty slice (never nil) when the user has no active groups.
	ListUserActiveGroups(ctx context.Context, userID string) ([]string, error)
}
