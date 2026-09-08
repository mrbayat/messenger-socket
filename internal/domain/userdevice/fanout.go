package userdevice

import "context"

// DevicesChangedData is the `data` payload of user:update:devices.
// UserID is the owner whose registered device list changed, not the
// recipient.
type DevicesChangedData struct {
	UserID string `json:"userId"`
}

// DevicesChangedFanOut pushes user:update:devices to the owner's
// live sessions and to presence subscribers watching that user.
// Best-effort and synchronous on the Kafka consume path: Redis/route
// failures are logged and swallowed. Never panics. Never fails the
// consumer.
//
// Used by: userdeviceschanged Kafka handler and sessionlogout
// (after SESSION_LOGOUT). The callers decode the envelope; this
// port does not know Kafka.
type DevicesChangedFanOut interface {
	FanOut(ctx context.Context, userID string)
}
