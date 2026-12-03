// Package devicesyncclient is the infrastructure-side adapter for
// device-sync-service's DeviceSyncService RPCs. It wraps the generated
// stub, translates between protobuf and domain types, and applies a
// default per-call timeout from config when the caller has no deadline.
//
// Metadata (x-api-key) is attached by the unary client interceptor
// installed by manager.dial; the key is never logged here.
package devicesyncclient

import (
	"context"
	"errors"
	"fmt"

	"socket-gateway-service/internal/application/port"
	"socket-gateway-service/internal/domain/devicesync"
	"socket-gateway-service/internal/infrastructure/config"
	pb "socket-gateway-service/internal/infrastructure/grpc/gen/device_sync/v1"
	"socket-gateway-service/internal/infrastructure/grpc/manager"
)

var _ port.DeviceSyncClient = (*Client)(nil)

type Client struct {
	stub    pb.DeviceSyncServiceClient
	timeout config.GRPCServiceConfig
}

func New(m *manager.ConnectionManager, cfg config.GRPCConfig) (*Client, error) {
	conn, err := m.Get(manager.DeviceSync)
	if err != nil {
		return nil, fmt.Errorf("device-sync client: %w", err)
	}
	return &Client{
		stub:    pb.NewDeviceSyncServiceClient(conn),
		timeout: cfg.DeviceSync,
	}, nil
}

func (c *Client) withTimeout(ctx context.Context) (context.Context, context.CancelFunc) {
	if _, ok := ctx.Deadline(); ok {
		return ctx, func() {}
	}
	return context.WithTimeout(ctx, c.timeout.Timeout)
}

func (c *Client) RequestBootstrap(ctx context.Context, req devicesync.RequestBootstrapRequest) (devicesync.RequestBootstrapResponse, error) {
	if req.UserID == "" {
		return devicesync.RequestBootstrapResponse{}, errors.New("RequestBootstrap: UserID is required")
	}
	if req.DeviceID == "" {
		return devicesync.RequestBootstrapResponse{}, errors.New("RequestBootstrap: DeviceID is required")
	}
	ctx, cancel := c.withTimeout(ctx)
	defer cancel()

	resp, err := c.stub.RequestBootstrap(ctx, &pb.RequestBootstrapRequest{
		UserId:   req.UserID,
		DeviceId: req.DeviceID,
		IsMobile: req.IsMobile,
	})
	if err != nil {
		return devicesync.RequestBootstrapResponse{}, mapRPCError(err)
	}
	return devicesync.RequestBootstrapResponse{
		Session:                 fromProtoSession(resp.GetSession()),
		BootstrapTimeoutSeconds: resp.GetBootstrapTimeoutSeconds(),
		Scope:                   fromProtoScope(resp.GetScope()),
		TimestampMs:             resp.GetTimestampMs(),
	}, nil
}

func (c *Client) AcceptBootstrap(ctx context.Context, req devicesync.AcceptBootstrapRequest) (devicesync.AcceptBootstrapResponse, error) {
	if req.TargetDeviceID == "" {
		return devicesync.AcceptBootstrapResponse{}, errors.New("AcceptBootstrap: TargetDeviceID is required")
	}
	if req.CallerDeviceID == "" {
		return devicesync.AcceptBootstrapResponse{}, errors.New("AcceptBootstrap: CallerDeviceID is required")
	}
	if req.SessionID == "" {
		return devicesync.AcceptBootstrapResponse{}, errors.New("AcceptBootstrap: SessionID is required")
	}
	ctx, cancel := c.withTimeout(ctx)
	defer cancel()

	resp, err := c.stub.AcceptBootstrap(ctx, &pb.AcceptBootstrapRequest{
		SessionId:      req.SessionID,
		TargetDeviceId: req.TargetDeviceID,
		CallerDeviceId: req.CallerDeviceID,
		ChatsCount:     req.ChatsCount,
	})
	if err != nil {
		return devicesync.AcceptBootstrapResponse{}, mapRPCError(err)
	}
	return devicesync.AcceptBootstrapResponse{
		Session:                  fromProtoSession(resp.GetSession()),
		Scope:                    fromProtoScope(resp.GetScope()),
		EstimatedDurationSeconds: resp.GetEstimatedDurationSeconds(),
	}, nil
}

func (c *Client) AppendBatch(ctx context.Context, req devicesync.AppendBatchRequest) (devicesync.AppendBatchResponse, error) {
	if req.TargetDeviceID == "" {
		return devicesync.AppendBatchResponse{}, errors.New("AppendBatch: TargetDeviceID is required")
	}
	if req.CallerDeviceID == "" {
		return devicesync.AppendBatchResponse{}, errors.New("AppendBatch: CallerDeviceID is required")
	}
	if req.SessionID == "" {
		return devicesync.AppendBatchResponse{}, errors.New("AppendBatch: SessionID is required")
	}
	ctx, cancel := c.withTimeout(ctx)
	defer cancel()

	resp, err := c.stub.AppendBatch(ctx, &pb.AppendBatchRequest{
		SessionId:      req.SessionID,
		TargetDeviceId: req.TargetDeviceID,
		CallerDeviceId: req.CallerDeviceID,
		BatchIndex:     req.BatchIndex,
		Conversations:  copyBytes(req.Conversations),
		ClientState:    copyBytes(req.ClientState),
	})
	if err != nil {
		return devicesync.AppendBatchResponse{}, mapRPCError(err)
	}
	return devicesync.AppendBatchResponse{
		Session:     fromProtoSession(resp.GetSession()),
		Outcome:     fromProtoOutcome(resp.GetOutcome()),
		BatchIndex:  resp.GetBatchIndex(),
		IsLastBatch: resp.GetIsLastBatch(),
	}, nil
}

func (c *Client) GetConversations(ctx context.Context, req devicesync.GetConversationsRequest) (devicesync.GetConversationsResponse, error) {
	if req.CallerUserID == "" {
		return devicesync.GetConversationsResponse{}, errors.New("GetConversations: CallerUserID is required")
	}
	if req.CallerDeviceID == "" {
		return devicesync.GetConversationsResponse{}, errors.New("GetConversations: CallerDeviceID is required")
	}
	if req.SessionID == "" {
		return devicesync.GetConversationsResponse{}, errors.New("GetConversations: SessionID is required")
	}
	ctx, cancel := c.withTimeout(ctx)
	defer cancel()

	resp, err := c.stub.GetConversations(ctx, &pb.GetConversationsRequest{
		SessionId:      req.SessionID,
		CallerUserId:   req.CallerUserID,
		CallerDeviceId: req.CallerDeviceID,
		BatchIndex:     req.BatchIndex,
		IsMobile:       req.IsMobile,
	})
	if err != nil {
		return devicesync.GetConversationsResponse{}, mapRPCError(err)
	}
	return devicesync.GetConversationsResponse{
		SessionID:     resp.GetSessionId(),
		BatchIndex:    resp.GetBatchIndex(),
		Conversations: copyBytes(resp.GetConversations()),
		ClientState:   copyBytes(resp.GetClientState()),
	}, nil
}

func (c *Client) CompleteBootstrap(ctx context.Context, req devicesync.CompleteBootstrapRequest) (devicesync.CompleteBootstrapResponse, error) {
	if req.CallerUserID == "" {
		return devicesync.CompleteBootstrapResponse{}, errors.New("CompleteBootstrap: CallerUserID is required")
	}
	if req.CallerDeviceID == "" {
		return devicesync.CompleteBootstrapResponse{}, errors.New("CompleteBootstrap: CallerDeviceID is required")
	}
	if req.SessionID == "" {
		return devicesync.CompleteBootstrapResponse{}, errors.New("CompleteBootstrap: SessionID is required")
	}
	ctx, cancel := c.withTimeout(ctx)
	defer cancel()

	resp, err := c.stub.CompleteBootstrap(ctx, &pb.CompleteBootstrapRequest{
		SessionId:      req.SessionID,
		CallerUserId:   req.CallerUserID,
		CallerDeviceId: req.CallerDeviceID,
		IsMobile:       req.IsMobile,
	})
	if err != nil {
		return devicesync.CompleteBootstrapResponse{}, mapRPCError(err)
	}
	return devicesync.CompleteBootstrapResponse{
		Session:          fromProtoSession(resp.GetSession()),
		AlreadyCompleted: resp.GetAlreadyCompleted(),
	}, nil
}

func (c *Client) GetSessionInfo(ctx context.Context, req devicesync.GetSessionInfoRequest) (devicesync.GetSessionInfoResponse, error) {
	if req.DeviceID == "" {
		return devicesync.GetSessionInfoResponse{}, errors.New("GetSessionInfo: DeviceID is required")
	}
	if req.CallerUserID == "" {
		return devicesync.GetSessionInfoResponse{}, errors.New("GetSessionInfo: CallerUserID is required")
	}
	if req.CallerDeviceID == "" {
		return devicesync.GetSessionInfoResponse{}, errors.New("GetSessionInfo: CallerDeviceID is required")
	}
	ctx, cancel := c.withTimeout(ctx)
	defer cancel()

	resp, err := c.stub.GetSessionInfo(ctx, &pb.GetSessionInfoRequest{
		DeviceId:       req.DeviceID,
		CallerUserId:   req.CallerUserID,
		CallerDeviceId: req.CallerDeviceID,
		IsMobile:       req.IsMobile,
	})
	if err != nil {
		return devicesync.GetSessionInfoResponse{}, mapRPCError(err)
	}
	return devicesync.GetSessionInfoResponse{Session: fromProtoSession(resp.GetSession())}, nil
}
