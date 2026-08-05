package port

import (
	"context"

	"socket-gateway-service/internal/domain/deviceeventstore"
)

// DeviceEventStoreClient is the application-side abstraction over the
// device-event-store gRPC service. Methods take and return domain /
// clean Go types so use cases never import the generated protobuf
// package — that translation is the infrastructure adapter's job.
//
// All methods are context-aware: the caller's deadline / cancellation
// propagates to the gRPC call. The infrastructure layer also applies a
// per-service default timeout from config so callers without their own
// deadline still get one.
//
// CURRENT CONSUMERS: Phase 3 device replay
// (devicereplay.Service.LoadBatch) via devicesync / IDENTIFY /
// DEVICE_SYNC_NEXT.
type DeviceEventStoreClient interface {
	// LoadBatch returns one page of persisted device events whose
	// device_seq is strictly greater than deviceEventSeq. HasMore is
	// true when more rows exist beyond this page (limit+1 pagination).
	// NextSeq is the highest device_seq in the returned page (or the
	// cursor the caller should advance to); see the upstream service
	// contract for exact cursor semantics.
	LoadBatch(ctx context.Context, deviceID string, deviceEventSeq int64) (LoadBatchResult, error)
}

// LoadBatchResult is the clean-Go shape of LoadBatchResponse.
type LoadBatchResult struct {
	Events  []deviceeventstore.Entity
	NextSeq int64
	HasMore bool
}
