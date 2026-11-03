// Package groupinternal is the infrastructure-side adapter for the
// group-service GroupInternalService. It wraps the generated stub,
// translates between protobuf and domain types (Adapter pattern), and
// applies a default per-call timeout from config so callers without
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
	pb "socket-gateway-service/internal/infrastructure/grpc/gen/group/v1"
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
	conn, err := m.Get(manager.Group)
	if err != nil {
		return nil, fmt.Errorf("group client: %w", err)
	}
	return &Client{
		stub:    pb.NewGroupInternalServiceClient(conn),
		timeout: cfg.Group,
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

// GetGroupConfig implements port.GroupInternalClient.
func (c *Client) GetGroupConfig(ctx context.Context, groupID string) (group.Group, error) {
	if groupID == "" {
		return group.Group{}, errors.New("GetGroupConfig: groupID is required")
	}

	ctx, cancel := c.withTimeout(ctx)
	defer cancel()

	resp, err := c.stub.GetGroupConfig(ctx, &pb.GetGroupInfoRequest{GroupId: groupID})
	if err != nil {
		return group.Group{}, grpcinfra.MapError(err)
	}
	return mapGroup(resp.GetGroup()), nil
}

// GetGroupMembers implements port.GroupInternalClient.
func (c *Client) GetGroupMembers(ctx context.Context, groupID string) (group.MemberList, error) {
	if groupID == "" {
		return group.MemberList{}, errors.New("GetGroupMembers: groupID is required")
	}

	ctx, cancel := c.withTimeout(ctx)
	defer cancel()

	resp, err := c.stub.GetGroupMembers(ctx, &pb.ListMembersRequest{GroupId: groupID})
	if err != nil {
		return group.MemberList{}, grpcinfra.MapError(err)
	}

	src := resp.GetMembers()
	out := group.MemberList{
		Members:    make([]group.Member, 0, len(src)),
		TotalCount: resp.GetTotalCount(),
	}
	for _, m := range src {
		if m == nil {
			continue
		}
		out.Members = append(out.Members, group.Member{
			UserID:   m.GetUserId(),
			Role:     group.MemberRole(m.GetRole()),
			JoinedAt: m.GetJoinedAt(),
		})
	}
	return out, nil
}

// ListUserActiveGroups implements port.GroupInternalClient.
func (c *Client) ListUserActiveGroups(ctx context.Context, userID string) ([]string, error) {
	if userID == "" {
		return nil, errors.New("ListUserActiveGroups: userID is required")
	}

	ctx, cancel := c.withTimeout(ctx)
	defer cancel()

	resp, err := c.stub.ListUserActiveGroups(ctx, &pb.ListUserActiveGroupsRequest{UserId: userID})
	if err != nil {
		return nil, grpcinfra.MapError(err)
	}

	ids := resp.GetGroupIds()
	if ids == nil {
		return []string{}, nil
	}
	out := make([]string, len(ids))
	copy(out, ids)
	return out, nil
}

func mapGroup(g *pb.Group) group.Group {
	if g == nil {
		return group.Group{}
	}
	mapped := group.Group{
		ID:           g.GetId(),
		Name:         g.GetName(),
		OwnerID:      g.GetOwnerId(),
		CreatedBy:    g.GetCreatedBy(),
		MembersCount: g.GetMembersCount(),
		AdminsCount:  g.GetAdminsCount(),
		MaxMembers:   g.GetMaxMembers(),
		Version:      g.GetVersion(),
		CreatedAt:    g.GetCreatedAt(),
		UpdatedAt:    g.GetUpdatedAt(),
		Settings:     mapSettings(g.GetGroupSettings()),
	}
	if g.Description != nil {
		d := g.GetDescription()
		mapped.Description = &d
	}
	return mapped
}

func mapSettings(s *pb.GroupSettings) group.Settings {
	if s == nil {
		return group.Settings{}
	}
	return group.Settings{
		EditGroupSettings: s.GetEditGroupSettings(),
		SendNewMessages:   s.GetSendNewMessages(),
		AddOtherMembers:   s.GetAddOtherMembers(),
		InviteViaLink:     s.GetInviteViaLink(),
		GroupID:           s.GetGroupId(),
		JoinPolicy:        group.JoinPolicy(s.GetJoinPolicy()),
		UpdatedAt:         s.GetUpdatedAt(),
	}
}

var _ port.GroupInternalClient = (*Client)(nil)
