package contact

import (
	"context"

	"socket-gateway-service/internal/domain/messaging"
)

// SyncFanOut pushes user:sync:contacts (newContacts, removeContacts,
// changeType) to every device of data.UserID except data.DeviceID (the
// device that triggered the update). All
// target rows are persisted in one DeviceEventStore AppendBatch call
// before any emit, and each device receives its store-assigned
// device_seq, so an offline device receives it on replay after
// reconnecting.
//
// Synchronous on the Kafka consume path. Returns an error when the
// user's device list cannot be resolved or the persist fails (nothing
// is emitted then); per-device emit failures are best-effort and
// recovered by replay.
//
// Used by: usercontactsupdated Kafka handler. The handler decodes and
// validates the envelope; this port does not know Kafka.
type SyncFanOut interface {
	FanOut(ctx context.Context, data messaging.UserContactsUpdatedData) error
}
