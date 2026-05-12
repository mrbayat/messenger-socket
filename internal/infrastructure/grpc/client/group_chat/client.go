// Package groupchat is the infrastructure-side adapter for the
// group-chat gRPC service (UserGroupsService). It wraps the
// generated stub, translates between protobuf and domain types
// (Adapter pattern), and applies a default per-call timeout from
// config so callers without their own deadline still get one.
//
// Errors from gRPC are translated through grpcinfra.MapError so the
// application layer never sees google.golang.org/grpc/* types.
//
// Symmetric in shape with user_account and user_presence clients —
// adding a new gRPC service follows this exact template.
package groupchat

import (
	"context"
	"fmt"

	"github.com/matfa/api-gateway-websocket/internal/domain/group"
	"github.com/matfa/api-gateway-websocket/internal/infrastructure/config"
	grpcinfra "github.com/matfa/api-gateway-websocket/internal/infrastructure/grpc"
	pb "github.com/matfa/api-gateway-websocket/internal/infrastructure/grpc/gen/group_chat/v1"
	"github.com/matfa/api-gateway-websocket/internal/infrastructure/grpc/manager"
)

// Client implements port.UserGroupsClient on top of the generated
// stub.
type Client struct {
	stub    pb.UserGroupsServiceClient
	timeout config.GRPCServiceConfig
}

// New builds the adapter. It resolves its own connection from the
// manager so service constructors can be added freely without each
// one needing a dedicated *grpc.ClientConn provider.
func New(m *manager.ConnectionManager, cfg config.GRPCConfig) (*Client, error) {
	conn, err := m.Get(manager.GroupChat)
	if err != nil {
		return nil, fmt.Errorf("group-chat client: %w", err)
	}
	return &Client{
		stub:    pb.NewUserGroupsServiceClient(conn),
		timeout: cfg.GroupChat,
	}, nil
}

// withTimeout returns a derived context bounded by the configured
// timeout if the caller's context has no deadline. When the caller
// already supplied a deadline we honour it unchanged.
func (c *Client) withTimeout(ctx context.Context) (context.Context, context.CancelFunc) {
	if _, ok := ctx.Deadline(); ok {
		return ctx, func() {}
	}
	return context.WithTimeout(ctx, c.timeout.Timeout)
}

// GetUserGroups implements port.UserGroupsClient. Returns a non-nil
// empty slice on a successful zero-membership response so callers
// don't need a nil guard.
func (c *Client) GetUserGroups(ctx context.Context, userID string) ([]string, error) {
	ctx, cancel := c.withTimeout(ctx)
	defer cancel()
	resp, err := c.stub.GetUserGroups(ctx, &pb.GetUserGroupsRequest{
		UserId: userID,
	})
	if err != nil {
		return nil, grpcinfra.MapError(err)
	}
	ids := resp.GetGroupIds()
	if ids == nil {
		return []string{}, nil
	}
	return ids, nil
}

// GetGroupUsers implements port.UserGroupsClient. Pre-sizes the
// returned slice (hot-path discipline; group member lists can be
// large). Uses proto-generated getters which are nil-safe.
func (c *Client) GetGroupUsers(ctx context.Context, groupID string) ([]group.GroupUser, error) {
	ctx, cancel := c.withTimeout(ctx)
	defer cancel()
	resp, err := c.stub.GetGroupUsers(ctx, &pb.GetGroupUsersRequest{
		GroupId: groupID,
	})
	if err != nil {
		return nil, grpcinfra.MapError(err)
	}
	users := resp.GetUsers()
	out := make([]group.GroupUser, 0, len(users))
	for _, u := range users {
		out = append(out, group.GroupUser{
			UserID: u.GetUserId(),
			Role:   u.GetRole(),
		})
	}
	return out, nil
}
