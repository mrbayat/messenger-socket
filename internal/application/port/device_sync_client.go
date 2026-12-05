package port

import (
	"context"

	"socket-gateway-service/internal/domain/devicesync"
)

// DeviceSyncClient is the application-side abstraction over
// device-sync-service's DeviceSyncService RPCs (s2s, x-api-key).
// Methods take and return domain types so callers never import the
// generated protobuf package.
//
// Errors wrap port.ErrGRPC* via MapError. Domain rejections carry an
// additional devicesync sentinel (errors.Is(err, devicesync.ErrSessionNotFound),
// ...) and still match the generic port.ErrGRPC* for their gRPC code.
// Structural validation failures are *devicesync.ValidationError
// (errors.As) and still match port.ErrGRPCInvalidArgument. An opaque
// INTERNAL from the server maps to port.ErrGRPCInternal only.
//
// CURRENT CONSUMERS: syncdevicerequestbootstrap (RequestBootstrap),
// syncdevicebootstrapaccepted (AcceptBootstrap), syncdevicebootstrapbatch
// (AppendBatch), syncdevicebootstrapsessioninfo (GetSessionInfo),
// syncdevicebootstrapgetconversions (GetConversations) and
// syncdevicebootstrapcompleted (CompleteBootstrap).
type DeviceSyncClient interface {
	RequestBootstrap(ctx context.Context, req devicesync.RequestBootstrapRequest) (devicesync.RequestBootstrapResponse, error)
	AcceptBootstrap(ctx context.Context, req devicesync.AcceptBootstrapRequest) (devicesync.AcceptBootstrapResponse, error)
	AppendBatch(ctx context.Context, req devicesync.AppendBatchRequest) (devicesync.AppendBatchResponse, error)
	GetConversations(ctx context.Context, req devicesync.GetConversationsRequest) (devicesync.GetConversationsResponse, error)
	CompleteBootstrap(ctx context.Context, req devicesync.CompleteBootstrapRequest) (devicesync.CompleteBootstrapResponse, error)
	GetSessionInfo(ctx context.Context, req devicesync.GetSessionInfoRequest) (devicesync.GetSessionInfoResponse, error)
}
