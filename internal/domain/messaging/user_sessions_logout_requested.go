package messaging

// UserSessionsLogoutRequestedEventData is the data block of a
// user.sessions.logout_requested Kafka envelope produced by the
// auth / session-management service: "log these specific device
// sessions of this user out NOW."
//
// FAN-OUT TARGET: one outbound SESSION_LOGOUT socket emit per
// entry in Devices, each addressed to room.UserDevice(UserID,
// deviceID). The consumer never reads or modifies any
// authoritative session state — it forwards the nudge to the
// device's UserDevice room; the client decides what to do with
// the signal (clear local state, navigate to login, etc.).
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
