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
