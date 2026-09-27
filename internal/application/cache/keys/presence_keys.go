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

// PresenceLastActivity is the per-device key holding the last-activity
// Unix timestamp (milliseconds) as a Redis string. Owned by the
// presence service; this gateway only reads it.
//
// Format:
//
//	presence:last_activity:{deviceID}
func PresenceLastActivity(deviceID string) string {
	return presencePrefix + "last_activity:" + deviceID
}

// PresenceSubscribers is the Hash of devices currently subscribed
// (watching) a given user's presence. Format:
//
//	presence:subs:{watchedUserID}
//
// Hash field = subscriberDeviceID, value = subscriberUserID.
// The TTL (1h) is refreshed on every Subscribe by
// presencesubscriber.Service — the presence-subscription mechanism
// for PRESENCE_UPDATE fan-out.
func PresenceSubscribers(watchedUserID string) string {
	return presencePrefix + "subs:" + watchedUserID
}
