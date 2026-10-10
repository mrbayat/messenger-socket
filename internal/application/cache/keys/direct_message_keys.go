package keys

// DirectMessageID builds the key that pins the server messageId and
// timestamp of one direct message to the sender's own clientMessageId,
// so a client resend gets the same values back. Format:
//
//	dm:msgid:{senderUserId}:{clientMessageId}
//
// Scoped by sender: a clientMessageId is only unique per client, and
// another user must never be able to claim this message's id.
// Gateway-internal and ephemeral: the TTL is redis.ttl.direct_message_id
// and must cover the client's resend window, or a late resend gets a
// new messageId.
func DirectMessageID(senderUserID, clientMessageID string) string {
	return "dm:msgid:" + senderUserID + ":" + clientMessageID
}
