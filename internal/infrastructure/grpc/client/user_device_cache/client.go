// Package userdevicecache is the infrastructure-side adapter for the
// signal-keys-service's UserDeviceService (CacheUserDevices RPC).
// It wraps the generated stub, translates between protobuf and the
// port's clean Go return type, and applies a default per-call
// timeout from config so callers without their own deadline still
// get one.
//
// Errors from gRPC are translated through grpcinfra.MapError so the
// application layer never sees google.golang.org/grpc/* types.
//
// Metadata (x-api-key) is attached automatically by the unary
// client interceptor installed by manager.dial — see
// internal/infrastructure/grpc/interceptor/metadata.go. The API
// key value is NEVER logged anywhere; it flows through
// metadata.AppendToOutgoingContext at the transport layer only.
//
// Structural sibling of internal/infrastructure/grpc/client/
// user_presence — same shape, different proto. One method today;
// adding more is one wrapper per RPC.
//
// The DI / config key remains "user_device_cache" (hydration peer);
// the wire service name is UserDeviceService, matching signal-keys.
package userdevicecache

import (
	"context"
	"errors"
	"fmt"

	"socket-gateway-service/internal/domain/userdevice"
	"socket-gateway-service/internal/infrastructure/config"
	grpcinfra "socket-gateway-service/internal/infrastructure/grpc"
	pb "socket-gateway-service/internal/infrastructure/grpc/gen/user_device/v1"
	"socket-gateway-service/internal/infrastructure/grpc/manager"
)

// Client implements port.UserDeviceCacheClient on top of the
// generated stub.
type Client struct {
	stub    pb.UserDeviceServiceClient
	timeout config.GRPCServiceConfig
}

// New builds the adapter. It resolves its own connection from the
// manager so service constructors can be added freely without each
// one needing a dedicated *grpc.ClientConn provider.
func New(m *manager.ConnectionManager, cfg config.GRPCConfig) (*Client, error) {
	conn, err := m.Get(manager.UserDeviceCache)
	if err != nil {
		return nil, fmt.Errorf("user-device-cache client: %w", err)
	}
	return &Client{
		stub:    pb.NewUserDeviceServiceClient(conn),
		timeout: cfg.UserDeviceCache,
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

// CacheUserDevices implements port.UserDeviceCacheClient.
//
// Translates the clean-Go input (userID string) into the proto
// request, invokes the stub, and unwraps the response's `cached`
// field. The x-api-key header is attached by the manager-level
// interceptor; this method never sees the API key.
//
// Errors from the stub are mapped through grpcinfra.MapError so
// caller-side errors.Is checks against port.ErrGRPC* sentinels
// work without an infrastructure import.
func (c *Client) CacheUserDevices(ctx context.Context, userID string) (bool, []userdevice.UserDeviceInfo, error) {
	if userID == "" {
		return false, nil, errors.New("CacheUserDevices: userID is required")
	}

	ctx, cancel := c.withTimeout(ctx)
	defer cancel()

	resp, err := c.stub.CacheUserDevices(ctx, &pb.CacheUserDevicesRequest{
		UserId: userID,
	})
	if err != nil {
		return false, nil, grpcinfra.MapError(err)
	}

	src := resp.GetDevices()
	devices := make([]userdevice.UserDeviceInfo, 0, len(src))
	for _, d := range src {
		if d == nil || d.GetDeviceId() == "" {
			continue
		}
		info := userdevice.UserDeviceInfo{
			DeviceID:         d.GetDeviceId(),
			DisplayName:      d.GetDisplayName(),
			Platform:         d.GetPlatform(),
			OS:               d.GetOs(),
			OSVersion:        d.GetOsVersion(),
			ScreenResolution: d.GetScreenResolution(),
			AppVersion:       d.GetAppVersion(),
		}
		if loc := d.GetLocation(); loc != nil {
			info.Location = &userdevice.DeviceLocation{
				Country:   loc.GetCountry(),
				City:      loc.GetCity(),
				IPAddress: loc.GetIpAddress(),
			}
		}
		devices = append(devices, info)
	}
	return resp.GetCached(), devices, nil
}
