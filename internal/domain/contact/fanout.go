package contact

import (
	"context"

	"socket-gateway-service/internal/domain/messaging"
)

// SyncFanOut pushes user:sync:contacts through the device-event
// substrate to every device of userID except excludedDeviceID (the
// device that triggered the update). Each target device gets its own
// device_seq and the event is persisted, so an offline device
// receives it on replay after reconnecting.
//
// Synchronous on the Kafka consume path. Returns an error only when
// the user's device list cannot be resolved; per-device dispatch
// failures are isolated inside EventDispatcher.
//
// Used by: usercontactsupdated Kafka handler. The handler decodes and
// validates the envelope; this port does not know Kafka.
type SyncFanOut interface {
	FanOut(ctx context.Context, userID, excludedDeviceID string, contacts []messaging.ContactData) error
}
