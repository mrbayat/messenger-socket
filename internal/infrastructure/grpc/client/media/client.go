// Package media is the infrastructure-side adapter for the media
// gRPC service. It wraps the generated stub and applies a default
// per-call timeout from config so callers without their own
// deadline still get one.
//
// Errors from gRPC are translated through grpcinfra.MapError so
// the application layer never sees google.golang.org/grpc/* types.
//
// Metadata (x-api-key) is attached automatically by the unary
// client interceptor installed by manager.dial — see
// internal/infrastructure/grpc/interceptor/metadata.go. The API
// key value is NEVER logged anywhere; it flows through
// metadata.AppendToOutgoingContext at the transport layer only.
//
// Eleven RPC methods, each a thin wrapper around the generated
// stub method: withTimeout → stub call → MapError. Per-method
// boilerplate is intentionally uniform — mirrors the existing
// gRPC clients (user_presence, user_account).
//
// Sibling of internal/infrastructure/grpc/client/user_presence —
// same shape, different proto. Per-method bodies differ ONLY in
// the stub call.
package media

import (
	"context"
	"fmt"

	"socket-gateway-service/internal/infrastructure/config"
	grpcinfra "socket-gateway-service/internal/infrastructure/grpc"
	mediapb "socket-gateway-service/internal/infrastructure/grpc/gen/media/v1"
	"socket-gateway-service/internal/infrastructure/grpc/manager"
)

// Client implements port.MediaClient on top of the generated stub.
type Client struct {
	stub    mediapb.MediaServiceClient
	timeout config.GRPCServiceConfig
}

// New builds the adapter. It resolves its own connection from the
// manager so service constructors can be added freely without each
// one needing a dedicated *grpc.ClientConn provider.
func New(m *manager.ConnectionManager, cfg config.GRPCConfig) (*Client, error) {
	conn, err := m.Get(manager.Media)
	if err != nil {
		return nil, fmt.Errorf("media client: %w", err)
	}
	return &Client{
		stub:    mediapb.NewMediaServiceClient(conn),
		timeout: cfg.Media,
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

// ─── Room lifecycle ─────────────────────────────────────────────

// CreateRoom implements port.MediaClient.
func (c *Client) CreateRoom(ctx context.Context, req *mediapb.CreateRoomRequest) (*mediapb.CreateRoomResponse, error) {
	ctx, cancel := c.withTimeout(ctx)
	defer cancel()
	resp, err := c.stub.CreateRoom(ctx, req)
	if err != nil {
		return nil, grpcinfra.MapError(err)
	}
	return resp, nil
}

// LeaveRoom implements port.MediaClient.
func (c *Client) LeaveRoom(ctx context.Context, req *mediapb.LeaveRoomRequest) (*mediapb.LeaveRoomResponse, error) {
	ctx, cancel := c.withTimeout(ctx)
	defer cancel()
	resp, err := c.stub.LeaveRoom(ctx, req)
	if err != nil {
		return nil, grpcinfra.MapError(err)
	}
	return resp, nil
}

// EndRoom implements port.MediaClient.
func (c *Client) EndRoom(ctx context.Context, req *mediapb.EndRoomRequest) (*mediapb.EndRoomResponse, error) {
	ctx, cancel := c.withTimeout(ctx)
	defer cancel()
	resp, err := c.stub.EndRoom(ctx, req)
	if err != nil {
		return nil, grpcinfra.MapError(err)
	}
	return resp, nil
}

// ─── WebRTC transport ───────────────────────────────────────────

// CreateWebRtcTransport implements port.MediaClient.
func (c *Client) CreateWebRtcTransport(ctx context.Context, req *mediapb.CreateWebRtcTransportRequest) (*mediapb.CreateWebRtcTransportResponse, error) {
	ctx, cancel := c.withTimeout(ctx)
	defer cancel()
	resp, err := c.stub.CreateWebRtcTransport(ctx, req)
	if err != nil {
		return nil, grpcinfra.MapError(err)
	}
	return resp, nil
}

// ConnectWebRtcTransport implements port.MediaClient.
func (c *Client) ConnectWebRtcTransport(ctx context.Context, req *mediapb.ConnectWebRtcTransportRequest) (*mediapb.ConnectWebRtcTransportResponse, error) {
	ctx, cancel := c.withTimeout(ctx)
	defer cancel()
	resp, err := c.stub.ConnectWebRtcTransport(ctx, req)
	if err != nil {
		return nil, grpcinfra.MapError(err)
	}
	return resp, nil
}

// RestartIce implements port.MediaClient.
func (c *Client) RestartIce(ctx context.Context, req *mediapb.RestartIceRequest) (*mediapb.RestartIceResponse, error) {
	ctx, cancel := c.withTimeout(ctx)
	defer cancel()
	resp, err := c.stub.RestartIce(ctx, req)
	if err != nil {
		return nil, grpcinfra.MapError(err)
	}
	return resp, nil
}

// ─── Producer / consumer ────────────────────────────────────────

// Produce implements port.MediaClient.
func (c *Client) Produce(ctx context.Context, req *mediapb.ProduceRequest) (*mediapb.ProduceResponse, error) {
	ctx, cancel := c.withTimeout(ctx)
	defer cancel()
	resp, err := c.stub.Produce(ctx, req)
	if err != nil {
		return nil, grpcinfra.MapError(err)
	}
	return resp, nil
}

// Consume implements port.MediaClient.
func (c *Client) Consume(ctx context.Context, req *mediapb.ConsumeRequest) (*mediapb.ConsumeResponse, error) {
	ctx, cancel := c.withTimeout(ctx)
	defer cancel()
	resp, err := c.stub.Consume(ctx, req)
	if err != nil {
		return nil, grpcinfra.MapError(err)
	}
	return resp, nil
}

// SetConsumerPreferredLayers implements port.MediaClient.
func (c *Client) SetConsumerPreferredLayers(ctx context.Context, req *mediapb.SetConsumerPreferredLayersRequest) (*mediapb.SetConsumerPreferredLayersResponse, error) {
	ctx, cancel := c.withTimeout(ctx)
	defer cancel()
	resp, err := c.stub.SetConsumerPreferredLayers(ctx, req)
	if err != nil {
		return nil, grpcinfra.MapError(err)
	}
	return resp, nil
}

// GetProducers implements port.MediaClient.
func (c *Client) GetProducers(ctx context.Context, req *mediapb.GetProducersRequest) (*mediapb.GetProducersResponse, error) {
	ctx, cancel := c.withTimeout(ctx)
	defer cancel()
	resp, err := c.stub.GetProducers(ctx, req)
	if err != nil {
		return nil, grpcinfra.MapError(err)
	}
	return resp, nil
}

// MuteProducer implements port.MediaClient.
func (c *Client) MuteProducer(ctx context.Context, req *mediapb.MuteProducerRequest) (*mediapb.MuteProducerResponse, error) {
	ctx, cancel := c.withTimeout(ctx)
	defer cancel()
	resp, err := c.stub.MuteProducer(ctx, req)
	if err != nil {
		return nil, grpcinfra.MapError(err)
	}
	return resp, nil
}

// UnmuteProducer implements port.MediaClient.
func (c *Client) UnmuteProducer(ctx context.Context, req *mediapb.UnmuteProducerRequest) (*mediapb.UnmuteProducerResponse, error) {
	ctx, cancel := c.withTimeout(ctx)
	defer cancel()
	resp, err := c.stub.UnmuteProducer(ctx, req)
	if err != nil {
		return nil, grpcinfra.MapError(err)
	}
	return resp, nil
}

// ─── ICE / TURN ─────────────────────────────────────────────────

// CoturnConfig implements port.MediaClient.
func (c *Client) CoturnConfig(ctx context.Context, req *mediapb.CoturnConfigRequest) (*mediapb.CoturnConfigResponse, error) {
	ctx, cancel := c.withTimeout(ctx)
	defer cancel()
	resp, err := c.stub.CoturnConfig(ctx, req)
	if err != nil {
		return nil, grpcinfra.MapError(err)
	}
	return resp, nil
}
