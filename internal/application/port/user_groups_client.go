package port

import (
	"context"

	"github.com/matfa/api-gateway-websocket/internal/domain/group"
)

// UserGroupsClient is the application-side abstraction over the
// group-chat gRPC service (UserGroupsService). Methods take and
// return domain types so use cases never import the generated
// protobuf package — that translation is the infrastructure
// adapter's job.
//
// All methods are context-aware: the caller's deadline /
// cancellation propagates to the gRPC call. The infrastructure
// layer also applies a per-service default timeout from config so
// callers without their own deadline still get one.
type UserGroupsClient interface {
	// GetUserGroups returns every groupId the user belongs to. An
	// empty result is non-nil (`[]string{}`) so JSON / iteration
	// call sites don't need a nil check.
	GetUserGroups(ctx context.Context, userID string) ([]string, error)

	// GetGroupUsers returns every (userId, role) pair in the group.
	GetGroupUsers(ctx context.Context, groupID string) ([]group.GroupUser, error)
}
