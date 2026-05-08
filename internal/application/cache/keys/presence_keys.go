package keys

// Presence-domain cache keys. The active-chat record lives under a
// per-user key; future GROUP/CHANNEL membership queries will get their
// own builders here so the prefix and shape stay in one place.
const presencePrefix = "presence:"

// ActiveChatDirect is the per-user key holding the currently-open
// direct chat for that user. Format:
//
//	presence:user:{userID}:active_chat
func ActiveChatDirect(userID string) string {
	return presencePrefix + "user:" + userID + ":active_chat"
}

// PresenceDevicesOnline is the SET of currently-online device ids for
// a user. Use SCARD to count members.
//
// Format:
//
//	presence:{userID}
//
// The shape is inherited from the cross-platform contract; do not add
// additional segments without coordinating with every consumer.
func PresenceDevicesOnline(userID string) string {
	return presencePrefix + userID
}

// PresenceLastSeen is the per-user key holding the last-seen Unix
// timestamp (milliseconds) as a Redis string value.
//
// Format:
//
//	presence:last_seen:{userID}
func PresenceLastSeen(userID string) string {
	return presencePrefix + "last_seen:" + userID
}
