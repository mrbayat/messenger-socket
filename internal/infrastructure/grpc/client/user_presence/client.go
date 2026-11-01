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

	"socket-gateway-service/internal/domain/presence"
	"socket-gateway-service/internal/infrastructure/config"
	grpcinfra "socket-gateway-service/internal/infrastructure/grpc"
	pb "socket-gateway-service/internal/infrastructure/grpc/gen/user_presence/v1"
	"socket-gateway-service/internal/infrastructure/grpc/manager"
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
	return mapOnlineResponse(resp), nil
}

// AreUsersOnline implements port.UserPresenceClient via the upstream
// AreUsersOnline batch RPC. Results are keyed by userID; when the
// response echoes userId it is preferred, otherwise the positional
// request id is used (proto guarantees results[i] ↔ userIds[i]).
func (c *Client) AreUsersOnline(ctx context.Context, userIDs []string) (map[string]presence.IsUserOnlineResponse, error) {
	if len(userIDs) == 0 {
		return make(map[string]presence.IsUserOnlineResponse), nil
	}

	ctx, cancel := c.withTimeout(ctx)
	defer cancel()

	resp, err := c.stub.AreUsersOnline(ctx, &pb.AreUsersOnlineRequest{
		UserIds: userIDs,
	})
	if err != nil {
		return nil, grpcinfra.MapError(err)
	}

	results := resp.GetResults()
	out := make(map[string]presence.IsUserOnlineResponse, len(userIDs))
	for i, uid := range userIDs {
		if i >= len(results) {
			break
		}
		mapped := mapOnlineResponse(results[i])
		key := results[i].GetUserId()
		if key == "" {
			key = uid
		}
		out[key] = mapped
	}
	return out, nil
}

func mapOnlineResponse(resp *pb.IsUserOnlineResponse) presence.IsUserOnlineResponse {
	if resp == nil {
		return presence.IsUserOnlineResponse{}
	}
	return presence.IsUserOnlineResponse{
		Online:      resp.GetIsOnline(),
		DeviceCount: resp.GetOnlineDevices(),
		LastSeenAt:  resp.GetLastSeenAt(),
	}
}
