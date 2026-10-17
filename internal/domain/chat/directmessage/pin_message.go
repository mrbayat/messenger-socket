package directmessage

// PinChatMessagePayload is the inbound DTO for directchat:pin:message.
// ChatID and MessageID identify which message to pin; ReceiverUserID
// is the other participant of the direct chat. The authenticated
// session user is the pinner (senderUserId on the chat-state RPC).
type PinChatMessagePayload struct {
	ChatID         string `json:"chatId"`
	MessageID      string `json:"messageId"`
	ReceiverUserID string `json:"receiverUserId"`
}

// PinChatMessageAckPayload is the ACK sent to the originating socket
// after PinChatMessage succeeds. Minimal by design — the client
// already knows what it asked to pin.
type PinChatMessageAckPayload struct {
	ChatID    string `json:"chatId"`
	MessageID string `json:"messageId"`
}

// PinChatMessageEvent is the fanout payload that tells both users'
// live sessions that a message was pinned in this chat. DeviceID is
// the device that performed the pin.
type PinChatMessageEvent struct {
	ChatID    string `json:"chatId"`
	MessageID string `json:"messageId"`
	DeviceID  string `json:"deviceId"`
}
