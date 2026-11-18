package session

import "context"

// LogoutFanOut pushes SESSION_LOGOUT to each listed device of a user,
// then notifies presence subscribers via user:update:devices {userId}
// so they refresh that user's device list. All SESSION_LOGOUT rows are
// persisted in one DeviceEventStore AppendBatch call before any emit,
// and each device receives its store-assigned device_seq, so an
// offline device receives it on replay after reconnecting.
//
// Synchronous on the Kafka consume path. Returns an error when the
// persist fails; nothing is emitted and user:update:devices is not
// sent then. Per-device emit failures are best-effort and recovered
// by replay.
//
// Used by: usersessionslogoutrequested (legacy devices[]) and
// userauthevents (outbox deviceId) Kafka handlers. Handlers decode
// and validate; this port does not know Kafka.
type LogoutFanOut interface {
	FanOut(ctx context.Context, userID string, devices []string) error
}
