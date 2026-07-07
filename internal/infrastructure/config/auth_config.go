package config

import "time"

// AuthConfig holds the per-event authentication runtime knobs. Like
// IdentifyConfig, its values are env-sourced with a default applied at
// Load time and are intentionally NOT part of the hard Config.Validate
// chain.
type AuthConfig struct {
	// AccessTokenExpiryGracePeriod is how long PAST a session's
	// TokenExpireTime an already-connected socket may keep sending
	// events before it is force-disconnected.
	//
	// Two-tier behaviour of the per-event auth guard once the token is
	// expired (now > TokenExpireTime):
	//   - overdue <= grace → the client is notified with
	//     auth:access-token:expired but the socket stays connected and
	//     the current event is still processed (grace window).
	//   - overdue >  grace → the client is notified, then the socket is
	//     disconnected and the event is dropped.
	//
	// Parsed as a Go duration (e.g. "2m", "90s"). Default 2m when the
	// env var is unset.
	AccessTokenExpiryGracePeriod time.Duration `mapstructure:"ACCESS_TOKEN_EXPIRY_GRACE_PERIOD"`
}
