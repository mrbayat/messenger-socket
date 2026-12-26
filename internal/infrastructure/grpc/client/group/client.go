// Package groupinternal is the infrastructure-side adapter for the
// group-service GroupInternalService. It wraps the generated stub,
// translates between protobuf and application types (Adapter pattern),
// and applies a default per-call timeout from config so callers without
// their own deadline still get one.
//
// Errors from gRPC are translated through grpcinfra.MapError so the
// application layer never sees google.golang.org/grpc/* types.
package groupinternal

import (
	"context"
	"errors"
	"fmt"

	"socket-gateway-service/internal/application/port"
	"socket-gateway-service/internal/domain/group"
	"socket-gateway-service/internal/infrastructure/config"
	grpcinfra "socket-gateway-service/internal/infrastructure/grpc"
	pb "socket-gateway-service/internal/infrastructure/grpc/gen/group_messaging/v1"
	"socket-gateway-service/internal/infrastructure/grpc/manager"
)

// Client implements port.GroupInternalClient on top of the generated stub.
type Client struct {
	stub    pb.GroupInternalServiceClient
	timeout config.GRPCServiceConfig
}

// New builds the adapter. It resolves its own connection from the
// manager so service constructors can be added freely without each one
// needing a dedicated *grpc.ClientConn provider.
func New(m *manager.ConnectionManager, cfg config.GRPCConfig) (*Client, error) {
	conn, err := m.Get(manager.GroupMessaging)
	if err != nil {
		return nil, fmt.Errorf("group client: %w", err)
	}
	return &Client{
		stub:    pb.NewGroupInternalServiceClient(conn),
		timeout: cfg.GroupMessaging,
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

// GetGroupMembers implements port.GroupInternalClient.
func (c *Client) GetGroupMembers(ctx context.Context, groupID string) ([]string, error) {
	if groupID == "" {
		return nil, errors.New("GetGroupMembers: groupID is required")
	}

	ctx, cancel := c.withTimeout(ctx)
	defer cancel()

	resp, err := c.stub.GetGroupMembers(ctx, &pb.GetGroupMembersRequest{GroupId: groupID})
	if err != nil {
		return nil, grpcinfra.MapError(err)
	}

	ids := resp.GetUserIds()
	if ids == nil {
		return []string{}, nil
	}
	out := make([]string, len(ids))
	copy(out, ids)
	return out, nil
}

// ListUserGroups implements port.GroupInternalClient.
func (c *Client) ListUserGroups(ctx context.Context, userID string) ([]group.UserGroup, error) {
	if userID == "" {
		return nil, errors.New("ListUserGroups: userID is required")
	}

	ctx, cancel := c.withTimeout(ctx)
	defer cancel()

	resp, err := c.stub.ListUserGroups(ctx, &pb.ListUserGroupsRequest{UserId: userID})
	if err != nil {
		return nil, grpcinfra.MapError(err)
	}

	entries := resp.GetGroups()
	if entries == nil {
		return []group.UserGroup{}, nil
	}
	out := make([]group.UserGroup, 0, len(entries))
	for _, e := range entries {
		if e == nil || e.GetGroupId() == "" {
			continue
		}
		out = append(out, group.UserGroup{
			GroupID:   e.GetGroupId(),
			IsActive:  e.GetIsActive(),
			CreatedBy: e.GetCreatedBy(),
			JoinedAt:  e.GetJoinedAt(),
		})
	}
	return out, nil
}

// GetUserGroupsVersion implements port.GroupInternalClient.
func (c *Client) GetUserGroupsVersion(ctx context.Context, userID string) (string, error) {
	if userID == "" {
		return "", errors.New("GetUserGroupsVersion: userID is required")
	}

	ctx, cancel := c.withTimeout(ctx)
	defer cancel()

	resp, err := c.stub.GetUserGroupsVersion(ctx, &pb.GetUserGroupsVersionRequest{UserId: userID})
	if err != nil {
		return "", grpcinfra.MapError(err)
	}
	return resp.GetVersion(), nil
}

var _ port.GroupInternalClient = (*Client)(nil)
