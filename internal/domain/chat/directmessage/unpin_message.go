package directmessage

// UnpinChatMessagePayload is the inbound DTO for directchat:unpin:message.
// ChatID and MessageID identify which pin to remove. ReceiverUserID is
// optional: when set it is the other participant and both users are
// notified; when empty only the actor's sessions are notified. The
// authenticated session user is the actor (senderUserId on the
// chat-state RPC).
type UnpinChatMessagePayload struct {
	ChatID         string `json:"chatId"`
	MessageID      string `json:"messageId"`
	ReceiverUserID string `json:"receiverUserId"`
}

// UnpinChatMessageAckPayload is the ACK sent to the originating socket
// after UnpinChatMessage succeeds.
type UnpinChatMessageAckPayload struct {
	ChatID    string `json:"chatId"`
	MessageID string `json:"messageId"`
}

// UnpinChatMessageEvent is the fanout payload that tells both users'
// live sessions that a message was unpinned. DeviceID is the device
// that performed the unpin.
type UnpinChatMessageEvent struct {
	ChatID    string `json:"chatId"`
	MessageID string `json:"messageId"`
	DeviceID  string `json:"deviceId"`
}
