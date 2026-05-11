package keys

// Presence-domain cache keys.
//
// Phase 9 modelled "the chat a user is currently looking at" as one
// key per user (presence:user:{userID}:active_chat). Phase 18 replaces
// that with a two-SET multi-device model: ChatActiveUsers tracks
// chat-level membership; UserChatDevices tracks per-user-in-chat
// device fan-out. Both are SETs with the same TTL; lazy cleanup keeps
// chat-level membership in sync as a user's last device drops.
const presencePrefix = "presence:"

// ChatActiveUsers is the SET of users currently active in a chat.
// Format:
//
//	chat:activate:{chatID}:users
//
// Members are userID strings. TTL is refreshed on Activate/Refresh by
// the active-chat-session service. Single SET per chat — independent
// of chat type — because the storage layer doesn't need the chat type
// to answer "is userID active in chatID?".
func ChatActiveUsers(chatID string) string {
	return "chat:activate:" + chatID + ":users"
}

// UserChatDevices is the SET of devices a given user has active in a
// given chat. Format:
//
//	use:activate:{userID}:chat:{chatID}:devices
//
// IMPORTANT: the literal "use:" prefix (truncated from "user:") is
// intentional and is preserved bit-for-bit from the cross-service
// contract. It looks like a typo but every consumer (mobile, web,
// other services) reads the same key. Do NOT "correct" the spelling
// without coordinating a fleet-wide migration; doing so silently
// strands every existing membership entry under the old key. Same
// handling as the "conversion:" prefix in unread_keys.go.
func UserChatDevices(userID, chatID string) string {
	return "use:activate:" + userID + ":chat:" + chatID + ":devices"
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
