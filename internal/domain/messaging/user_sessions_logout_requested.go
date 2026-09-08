package messaging

// UserSessionsLogoutRequestedEventData is the data block of a
// user.sessions.logout_requested Kafka envelope produced by the
// auth / session-management service: "log these specific device
// sessions of this user out NOW."
//
// FAN-OUT TARGET: one outbound SESSION_LOGOUT socket emit per
// entry in Devices, each addressed to the listed device, then
// user:update:devices {userId} to presence subscribers of that
// user (same DevicesChangedFanOut as user.devices.changed).
//
// CONTRACT INVARIANTS (enforced by the handler's validator):
//   - UserID is required + non-empty (defines the per-device room
//     prefix; without it there is no room to emit to).
//   - Devices is required + non-empty (zero-device events are a
//     no-op and skipped; producer is expected not to send them).
//   - Every Devices entry is a non-empty string (a single bad
//     entry is treated as a malformed event today — skipped
//     wholesale; if partial-tolerance becomes required, change
//     the handler's validation, not this struct).
//
// Adding fields is a coordinated cross-service change with the
// producer. Keep minimal until product genuinely needs more on
// the wire — a `reason` field is the obvious extension if
// clients ever need to show different UX for password-change vs
// admin-force-logout.
type UserSessionsLogoutRequestedEventData struct {
	UserID  string   `json:"userId"`
	Devices []string `json:"devices"`
}
