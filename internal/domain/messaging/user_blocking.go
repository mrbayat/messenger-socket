package messaging

import "time"

// UserBlockedData is the Data payload of a TopicUserBlockingEvents
// envelope whose Action == ActionUserBlocked. JSON tags use camelCase
// to match the cross-platform producer contract bit-for-bit.
//
// The same struct is reused as the outbound socket-event payload —
// the wire shape is identical and the spec forbids unnecessary
// mapping between near-duplicate types.
type UserBlockedData struct {
	BlockedID string `json:"blockedId"`
	BlockerID string `json:"blockerId"`
}

// UserUnblockedData is the Data payload of a TopicUserBlockingEvents
// envelope whose Action == ActionUserUnblocked. Like its blocked
// counterpart, this struct doubles as the outbound socket payload.
//
// UnblockedAt is *time.Time because the wire contract is Date | null.
// time.Time's zero value (0001-01-01T00:00:00Z) is a real timestamp
// and would JSON-encode as one — confusing every client that branches
// on null. *time.Time round-trips null correctly: nil → null, set →
// RFC3339 string.
type UserUnblockedData struct {
	BlockedID   string     `json:"blockedId"`
	BlockerID   string     `json:"blockerId"`
	UnblockedAt *time.Time `json:"unblockedAt"`
}
