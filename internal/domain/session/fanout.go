package session

import "context"

// LogoutFanOut pushes SESSION_LOGOUT through the device-event
// substrate to each listed device of a user, then notifies presence
// subscribers via user:update:devices {userId} so they refresh that
// user's device list.
//
// Best-effort and synchronous on the Kafka consume path: substrate
// per-device failures are isolated inside EventDispatcher. Never
// panics. Never fails the consumer.
//
// Used by: usersessionslogoutrequested Kafka handler. The handler
// decodes and validates the envelope; this port does not know Kafka.
type LogoutFanOut interface {
	FanOut(ctx context.Context, userID string, devices []string)
}
