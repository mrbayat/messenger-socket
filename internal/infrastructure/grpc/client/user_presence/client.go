// Package userpresence is the infrastructure-side adapter for the
// user-presence gRPC service. It wraps the generated stub, translates
// between protobuf and domain types (Adapter pattern), and applies a
// default per-call timeout from config so callers without their own
// deadline still get one.
//
// Errors from gRPC are translated through grpcinfra.MapError so the
// application layer never sees google.golang.org/grpc/* types.
package userpresence

import (
	"context"
	"fmt"

	"github.com/matfa/api-gateway-websocket/internal/domain/presence"
	"github.com/matfa/api-gateway-websocket/internal/infrastructure/config"
	grpcinfra "github.com/matfa/api-gateway-websocket/internal/infrastructure/grpc"
	pb "github.com/matfa/api-gateway-websocket/internal/infrastructure/grpc/gen/user_presence/v1"
	"github.com/matfa/api-gateway-websocket/internal/infrastructure/grpc/manager"
)

// Client implements port.UserPresenceClient on top of the generated stub.
type Client struct {
	stub    pb.UserPresenceServiceClient
	timeout config.GRPCServiceConfig
}

// New builds the adapter. It resolves its own connection from the
// manager so service constructors can be added freely without each one
// needing a dedicated *grpc.ClientConn provider.
func New(m *manager.ConnectionManager, cfg config.GRPCConfig) (*Client, error) {
	conn, err := m.Get(manager.UserPresence)
	if err != nil {
		return nil, fmt.Errorf("user-presence client: %w", err)
	}
	return &Client{
		stub:    pb.NewUserPresenceServiceClient(conn),
		timeout: cfg.UserPresence,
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

// DeviceOnline implements port.UserPresenceClient.
func (c *Client) DeviceOnline(ctx context.Context, req presence.DeviceOnlineRequest) (presence.DeviceOnlineResponse, error) {
	ctx, cancel := c.withTimeout(ctx)
	defer cancel()
	resp, err := c.stub.DeviceOnline(ctx, &pb.DeviceOnlineRequest{
		UserId:        req.UserID,
		DeviceId:      req.DeviceID,
		DeviceType:    req.DeviceType,
		Platform:      req.Platform,
		ConnectedAtMs: req.ConnectedAtMS,
	})
	if err != nil {
		return presence.DeviceOnlineResponse{}, grpcinfra.MapError(err)
	}
	return presence.DeviceOnlineResponse{Success: resp.GetSuccess()}, nil
}

// DeviceHeartbeat implements port.UserPresenceClient.
func (c *Client) DeviceHeartbeat(ctx context.Context, req presence.DeviceHeartbeatRequest) (presence.DeviceHeartbeatResponse, error) {
	ctx, cancel := c.withTimeout(ctx)
	defer cancel()
	resp, err := c.stub.DeviceHeartbeat(ctx, &pb.DeviceHeartbeatRequest{
		UserId:      req.UserID,
		DeviceId:    req.DeviceID,
		SessionId:   req.SessionID,
		TimestampMs: req.TimestampMS,
	})

	if err != nil {
		return presence.DeviceHeartbeatResponse{}, grpcinfra.MapError(err)
	}

	return presence.DeviceHeartbeatResponse{Success: resp.GetSuccess()}, nil
}

// DeviceOffline implements port.UserPresenceClient.
func (c *Client) DeviceOffline(ctx context.Context, req presence.DeviceOfflineRequest) (presence.DeviceOfflineResponse, error) {
	ctx, cancel := c.withTimeout(ctx)
	defer cancel()
	resp, err := c.stub.DeviceOffline(ctx, &pb.DeviceOfflineRequest{
		UserId:   req.UserID,
		DeviceId: req.DeviceID,
	})
	if err != nil {
		return presence.DeviceOfflineResponse{}, grpcinfra.MapError(err)
	}
	return presence.DeviceOfflineResponse{Success: resp.GetSuccess()}, nil
}

// IsUserOnline implements port.UserPresenceClient.
func (c *Client) IsUserOnline(ctx context.Context, req presence.IsUserOnlineRequest) (presence.IsUserOnlineResponse, error) {
	ctx, cancel := c.withTimeout(ctx)
	defer cancel()
	resp, err := c.stub.IsUserOnline(ctx, &pb.IsUserOnlineRequest{
		UserId: req.UserID,
	})
	if err != nil {
		return presence.IsUserOnlineResponse{}, grpcinfra.MapError(err)
	}
	return presence.IsUserOnlineResponse{
		Online:      resp.GetOnline(),
		DeviceCount: resp.GetDeviceCount(),
		LastSeenAt:  resp.GetLastSeenAtMs(),
	}, nil
}
