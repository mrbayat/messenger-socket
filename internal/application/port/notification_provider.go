package port

import "context"

// NotificationProvider sends ONE notification to ONE user. Concrete
// implementations (FCM, APNS, web push, email, SMS, ...) implement
// this — multiple providers can coexist; future per-type routing
// selects which one handles which notificationType.
//
// CONTRACT:
//   - Returns nil on successful enqueue (the provider MAY deliver
//     asynchronously and MAY have its own retry policy; that's
//     internal to the provider).
//   - Returns a non-nil error on unrecoverable failure (invalid
//     credentials, malformed payload, etc.). The caller (the
//     dispatcher) logs + continues to the next user — provider
//     errors do NOT abort fan-out.
//   - Per-user — fan-out is the dispatcher's responsibility, not
//     the provider's. A provider implementation that batches
//     internally (e.g., FCM's send-multicast) MAY do so behind
//     this interface, but the dispatcher still calls Send once per
//     user.
type NotificationProvider interface {
	// Send delivers a notificationType notification with payload
	// to userID. payload is the raw map from the inbound
	// NotificationEventData — providers that need per-type schema
	// validation do it internally.
	//
	// payload is map[string]interface{} (not the `any` alias) to
	// match the cross-service NotificationEventData.Payload spelling
	// exactly; both forms are identical Go types, but the
	// interface{} spelling is the fixed cross-team contract.
	Send(ctx context.Context, userID, notificationType string, payload map[string]interface{}) error
}
