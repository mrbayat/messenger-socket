package keys

// Presence-domain cache keys.
//
// Phase 9 modelled "the chat a user is currently looking at" as one
// key per user (presence:user:{userID}:active_chat). Phase 18 replaces
// that with a THREE-SET multi-device model maintained in lock-step
// by activechatsession.Service:
//
//   - ChatActiveUsers(chatID)   — users active in a chat
//   - UserChatDevices(uid,cid)  — devices a user has active in a chat
//   - UserActiveChats(userID)   — chats a user is active in
//
// The third SET is the inverse-lookup of ChatActiveUsers from the
// user's perspective; without it, "which chats is this user
// active in?" would need a server-side scan. All three SETs share
// the same TTL, refreshed on Activate/Refresh; the lazy cleanup
// (atomic Lua in activechatsession/lua.go) keeps BOTH the
// chat-level membership AND the per-user-chats entry in sync as
// the user's last device for a chat drops.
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

// UserActiveChats is the SET of chats a given user is currently
// active in. Inverse-lookup of ChatActiveUsers from the user's
// perspective. Format:
//
//	user:activate:{userID}:chats
//
// SPELLING NOTE: this key uses the CORRECT "user:" prefix, NOT
// the historical "use:" typo carried by UserChatDevices. That
// typo is preserved bit-for-bit because it's an existing
// cross-service contract (mobile/web/other services read those
// keys); UserActiveChats is gateway-internal with no cross-service
// consumer yet, so the correct spelling is the natural choice.
// Do NOT "normalise" by adopting the typo here for symmetry — the
// typo is a documented historical wart, not a convention.
//
// Members are chatID strings. TTL is refreshed on Activate /
// Refresh; entries are removed (SREM) atomically inside the
// Deactivate Lua when the user's LAST device for the chat drops
// (the same condition under which the user is removed from
// ChatActiveUsers(chatID)). Redis auto-deletes the empty SET on
// SREM of the last member, so no orphan key remains when the user
// has no active chats.
func UserActiveChats(userID string) string {
	return "user:activate:" + userID + ":chats"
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
