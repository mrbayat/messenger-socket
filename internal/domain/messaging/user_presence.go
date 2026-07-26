package messaging

// PresenceStatus is the user's connection-state enum carried on the
// presence.user NATS subject (legacy Kafka topic user-presence). Typed
// string (not a bare `string`) so the switch in validateUserPresenceEvent
// — and any future business branching — can rely on the compiler to
// flag unhandled variants when a new state is added.
type PresenceStatus string

const (
	// PresenceStatusOnline — the user has at least one live connection.
	PresenceStatusOnline PresenceStatus = "ONLINE"

	// PresenceStatusOffline — the user has no live connections. The
	// associated LastSeenAt marks the moment of disconnect.
	PresenceStatusOffline PresenceStatus = "OFFLINE"
)

// UserPresenceEventData is the inner Data payload of the presence
// envelope on the presence.user NATS subject. JSON tags use
// lowerCamelCase to match the cross-platform producer contract
// bit-for-bit. Transport moved from Kafka to NATS; the envelope +
// data schema is unchanged.
//
// LastSeenAt is a Unix timestamp; the gateway treats it as opaque
// metadata (passed through to subscribers). Producer convention
// (seconds vs. milliseconds) is not enforced here — alignment is the
// producer's responsibility.
type UserPresenceEventData struct {
	Status     PresenceStatus `json:"status"`
	UserID     string         `json:"userId"`
	LastSeenAt int64          `json:"lastSeenAt"`
}
