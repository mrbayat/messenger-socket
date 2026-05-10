package presence

// ResolvedPresence is the privacy-aware view of a user's presence as
// observed by some viewer. Phase 17 unified this shape across every
// presence-aware event (CHAT_JOIN_ACK, user:presence:update, ...) so
// clients see one schema regardless of which event delivered it.
//
// Hidden shape (returned when visibility is denied or any underlying
// service errored): Status == nil, LastSeenAt == 0, OnlineDevices == 0.
//
// LastSeenAt is a Unix timestamp in MILLISECONDS — same unit as
// UserPresence.LastSeenAt (Phase 12). OnlineDevices was added in
// Phase 17 to preserve the data the Phase 16 chat-join contract was
// already exposing; both events now carry it for free.
//
// Status is a pointer so JSON serialises it as `null` (not omitted)
// when hidden — matches the cross-platform contract:
//
//	"status": "ONLINE" | "OFFLINE" | null
type ResolvedPresence struct {
	Status        *PresenceStatus `json:"status"`
	LastSeenAt    int64           `json:"lastSeenAt"`
	OnlineDevices int64           `json:"onlineDevices"`
}
