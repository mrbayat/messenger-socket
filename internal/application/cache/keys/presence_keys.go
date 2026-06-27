package keys

// Presence-domain cache keys.
const presencePrefix = "presence:"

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

// PresenceSubscribers is the SET of socket ids currently subscribed
// (present) for a given receiver. Format:
//
//	presence:subs:{receiverID}
//
// Members are the sender socket's socketID strings. The TTL (2h) is
// refreshed on every Subscribe by presencesubscriber.Service — the
// presence-subscription mechanism for PRESENCE_UPDATE fan-out.
func PresenceSubscribers(receiverID string) string {
	return presencePrefix + "subs:" + receiverID
}
