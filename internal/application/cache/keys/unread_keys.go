package keys

// ChatUnread builds the cache key for a per-(chat, user) unread
// message counter. Format:
//
//	conversion:unread:{chatID}:chat:{userID}:user
//
// IMPORTANT: the literal "conversion" prefix is intentional and is
// preserved bit-for-bit from the cross-service contract. It looks
// like a typo for "conversation" but every consumer (mobile, web,
// other services) reads the same key. Do NOT "correct" the spelling
// without coordinating a fleet-wide migration; doing so silently
// strands every existing counter under the old key.
func ChatUnread(chatID, userID string) string {
	return "conversion:unread:" + chatID + ":chat:" + userID + ":user"
}
