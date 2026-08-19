// Package messagestate is the infrastructure-side adapter for the
// message-state gRPC service.
//
// This package currently exists as an infrastructure-only
// building block (no wired use case yet). It wraps the generated
// stub, applies a per-call timeout, and translates gRPC errors via
// grpcinfra.MapError so application code does not need to import
// google.golang.org/grpc/*.
package messagestate

import (
	"context"
	"errors"
	"fmt"
	"time"

	"socket-gateway-service/internal/infrastructure/config"
	grpcinfra "socket-gateway-service/internal/infrastructure/grpc"
	"socket-gateway-service/internal/infrastructure/grpc/manager"

	"socket-gateway-service/internal/application/port"
	domain "socket-gateway-service/internal/domain/messagestate"
	grpcpb "socket-gateway-service/internal/infrastructure/grpc/gen/message_state/v1"
)

// Client implements port.MessageStateClient.
type Client struct {
	stub    grpcpb.MessageStateServiceClient
	timeout time.Duration
}

// New builds the adapter using a lazily-dialled connection
// from the shared gRPC connection manager.
func New(m *manager.ConnectionManager, cfg config.GRPCConfig) (*Client, error) {
	if m == nil {
		return nil, errors.New("message-state client: connection manager is required")
	}

	conn, err := m.Get(manager.MessageState)
	if err != nil {
		return nil, fmt.Errorf("message-state client: %w", err)
	}

	return &Client{
		stub:    grpcpb.NewMessageStateServiceClient(conn),
		timeout: cfg.MessageState.Timeout,
	}, nil
}

func (c *Client) withTimeout(ctx context.Context) (context.Context, context.CancelFunc) {
	if _, ok := ctx.Deadline(); ok {
		return ctx, func() {}
	}
	return context.WithTimeout(ctx, c.timeout)
}

// GetMessageStates implements port.MessageStateClient.
func (c *Client) GetMessageStates(ctx context.Context, userID string) ([]domain.ChatMessageState, error) {
	if userID == "" {
		return nil, errors.New("GetMessageStates: userID is required")
	}

	ctx, cancel := c.withTimeout(ctx)
	defer cancel()

	resp, err := c.stub.GetMessageStates(ctx, &grpcpb.GetMessageStatesRequest{UserId: userID})
	if err != nil {
		return nil, grpcinfra.MapError(err)
	}

	src := resp.GetStates()
	out := make([]domain.ChatMessageState, 0, len(src))
	for _, s := range src {
		if s == nil {
			continue
		}
		out = append(out, domain.ChatMessageState{
			ChatID:             s.GetChatId(),
			LastSeenMsgID:      s.GetLastSeenMsgId(),
			LastDeliveredMsgID: s.GetLastDeliveredMsgId(),
		})
	}
	return out, nil
}

var _ port.MessageStateClient = (*Client)(nil)
