package presence

// UserPresence is the gateway's domain answer to "is this user
// online?". It collapses three storage signals (online-devices set,
// last-seen cache, gRPC fallback) into one value object the
// application service hands back to callers.
//
// LastSeenAt is a Unix timestamp in MILLISECONDS. The unit is
// consistent with Phase 5/6's heartbeat contract (proto field
// `timestamp_ms`, use case using time.Now().UnixMilli()), so all
// gateway-side time math stays in one base.
type UserPresence struct {
	IsOnline      bool
	OnlineDevices int64
	LastSeenAt    int64
}
