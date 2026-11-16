package groupmessaging

import (
	"context"
	"time"

	"socket-gateway-service/internal/domain/messaging"
)

// ReceiptStatusFanOut pushes group:message:delivered:sync or
// group:message:read:sync to every device of data.SenderUserID. All
// target rows are persisted in one DeviceEventStore AppendBatch call
// before any emit, and each device receives its store-assigned
// device_seq, so an offline device receives it on replay after
// reconnecting.
//
// status 1 → group:message:delivered:sync
// status 2 → group:message:read:sync
//
// Synchronous on the Kafka consume path. Returns an error when the
// device list cannot be resolved or the persist fails (nothing is
// emitted then); per-device emit failures are best-effort and recovered
// by replay.
//
// Used by: groupreceiptstatus Kafka handler. The handler decodes and
// validates the envelope; this port does not know Kafka.
type ReceiptStatusFanOut interface {
	FanOut(ctx context.Context, data messaging.ReceiptStatusData, timestamp time.Time) error
}
