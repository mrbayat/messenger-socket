package keys

// MessageState builds the per-user message cursor cache key.
//
// Format: message_state:{userID}
//
// Value is a Redis HASH owned by message-state-service:
//
//	field = {kind}:{chatID}  (kind is "seen" or "delivered")
//	value = last message id for that cursor
func MessageState(userID string) string {
	return "message_state:" + userID
}

func MessageStateDeliveredField(chatID string) string {
	return "delivered:" + chatID
}

func MessageStateSeenField(chatID string) string {
	return "seen:" + chatID
}
