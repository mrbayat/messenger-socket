// Package deviceeventstore is the infrastructure-side adapter for the
// device-event-store gRPC service. It wraps the generated stub,
// translates between protobuf and domain types (Adapter pattern), and
// applies a default per-call timeout from config so callers without
// their own deadline still get one.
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
// user_account — same shape, different proto. One wrapper per RPC.
//
// Retry and circuit-breaker interceptors are installed by
// ConnectionManager.dial; the per-RPC retry policy lives in
// internal/infrastructure/grpc/method:
//
//   - LoadBatch (Phase 3 replay) is a pure read, classified idempotent.
//   - AppendBatch (DIRECT_MESSAGE_SEND persist) is classified
//     non-idempotent: idempotency_key is optional in the store
//     contract, so it is retried only on Unavailable. Send always sets
//     the key, so a client-driven resend of the same message is safe
//     on the store side.
package deviceeventstore

import (
	"context"
	"fmt"
	"time"

	"socket-gateway-service/internal/application/port"
	domain "socket-gateway-service/internal/domain/deviceeventstore"
	"socket-gateway-service/internal/infrastructure/config"
	grpcinfra "socket-gateway-service/internal/infrastructure/grpc"
	pb "socket-gateway-service/internal/infrastructure/grpc/gen/device_event_store/v1"
	"socket-gateway-service/internal/infrastructure/grpc/manager"
)

// Client implements port.DeviceEventStoreClient on top of the
// generated stub.
type Client struct {
	stub    pb.DeviceEventStoreServiceClient
	timeout config.GRPCServiceConfig
}

// New builds the adapter. It resolves its own connection from the
// manager so service constructors can be added freely without each
// one needing a dedicated *grpc.ClientConn provider.
func New(m *manager.ConnectionManager, cfg config.GRPCConfig) (*Client, error) {
	conn, err := m.Get(manager.DeviceEventStore)
	if err != nil {
		return nil, fmt.Errorf("device-event-store client: %w", err)
	}
	return &Client{
		stub:    pb.NewDeviceEventStoreServiceClient(conn),
		timeout: cfg.DeviceEventStore,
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

// LoadBatch implements port.DeviceEventStoreClient.
func (c *Client) LoadBatch(ctx context.Context, deviceID string, deviceEventSeq int64) (port.LoadBatchResult, error) {
	ctx, cancel := c.withTimeout(ctx)
	defer cancel()

	resp, err := c.stub.LoadBatch(ctx, &pb.LoadBatchRequest{
		DeviceId:       deviceID,
		DeviceEventSeq: deviceEventSeq,
	})
	if err != nil {
		return port.LoadBatchResult{}, grpcinfra.MapError(err)
	}
	return port.LoadBatchResult{
		Events:  mapEvents(resp.GetEvents()),
		NextSeq: resp.GetNextSeq(),
		HasMore: resp.GetHasMore(),
	}, nil
}

// AppendBatch implements port.DeviceEventStoreClient. Results are
// returned in the store's response order (= request order per the
// contract); length validation is the caller's job.
func (c *Client) AppendBatch(ctx context.Context, entries []domain.AppendEntry) ([]domain.AppendedEvent, error) {
	ctx, cancel := c.withTimeout(ctx)
	defer cancel()

	req := &pb.AppendBatchRequest{Entries: make([]*pb.AppendEntry, 0, len(entries))}
	for _, e := range entries {
		req.Entries = append(req.Entries, &pb.AppendEntry{
			DeviceId:       e.DeviceID,
			UserId:         e.UserID,
			EventType:      e.EventType,
			Payload:        e.Payload,
			IdempotencyKey: e.IdempotencyKey,
		})
	}

	resp, err := c.stub.AppendBatch(ctx, req)
	if err != nil {
		return nil, grpcinfra.MapError(err)
	}

	out := make([]domain.AppendedEvent, 0, len(resp.GetEvents()))
	for _, e := range resp.GetEvents() {
		out = append(out, domain.AppendedEvent{
			DeviceID:  e.GetDeviceId(),
			DeviceSeq: e.GetDeviceSeq(),
		})
	}
	return out, nil
}

func mapEvents(events []*pb.DeviceEvent) []domain.Entity {
	if len(events) == 0 {
		return nil
	}
	out := make([]domain.Entity, 0, len(events))
	for _, e := range events {
		if e == nil {
			continue
		}
		out = append(out, domain.Entity{
			DeviceID:  e.GetDeviceId(),
			UserID:    e.GetUserId(),
			DeviceSeq: e.GetDeviceSeq(),
			EventType: e.GetEventType(),
			Payload:   e.GetPayload(),
			CreatedAt: time.UnixMilli(e.GetCreatedAtUnixMs()),
		})
	}
	return out
}

// Compile-time assertion that Client satisfies the port interface.
var _ port.DeviceEventStoreClient = (*Client)(nil)
