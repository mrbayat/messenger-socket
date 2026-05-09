package chat

// ChatJoinAckData is the wire payload carried by the CHAT_JOIN_ACK
// event. JSON tags use camelCase to match the cross-platform contract.
//
// Presence is a pointer so JSON omits it entirely when the privacy
// policy denies viewing the target's last-seen — explicit absence is
// clearer to clients than misleading zero values, and `presence !=
// null` is a clean branch on the client side.
type ChatJoinAckData struct {
	ChatID   string                `json:"chatId"`
	UserID   string                `json:"userId"`
	ChatType ChatType              `json:"chatType"`
	Presence *ChatJoinPresenceView `json:"presence,omitempty"`
}

// ChatJoinPresenceView is the wire shape for presence inside
// CHAT_JOIN_ACK. It mirrors domain/presence.UserPresence today, but
// owning the wire shape here decouples the event payload from the
// domain type's evolution: a future field on UserPresence (debug-only,
// internal-only, schema-versioned, ...) won't accidentally leak into
// this client contract.
//
// LastSeenAt is a Unix timestamp in MILLISECONDS — same unit as
// presence.UserPresence.LastSeenAt; consistent with Phase 5/6/12
// time conventions across the gateway.
type ChatJoinPresenceView struct {
	IsOnline      bool  `json:"isOnline"`
	LastSeenAt    int64 `json:"lastSeenAt"`
	OnlineDevices int64 `json:"onlineDevices"`
}
