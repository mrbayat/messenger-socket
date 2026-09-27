package directmessage

type DirectChatSeenAckPayload struct {
	ChatID        string `json:"chatId"`
	SenderID      string `json:"senderId"`
	LastSeenMsgID string `json:"lastSeenMsgId"`
}

type DirectMessageSeenAckEcho struct {
	ChatID        string `json:"chatId"`
	LastSeenMsgID string `json:"lastSeenMsgId"`
}

type DirectMessageSeenEvent struct {
	ChatID        string `json:"chatId"`
	LastSeenMsgID string `json:"lastSeenMsgId"`
}

// DirectMessageSeenSyncEvent is the companion-device notify after a
// cursor-advancing DIRECT_MESSAGE_SEEN_ACK. DeviceID is the device
// that sent the ack so other sessions of the same user can ignore
// the frame when it is their own.
type DirectMessageSeenSyncEvent struct {
	ChatID        string `json:"chatId"`
	LastSeenMsgID string `json:"lastSeenMsgId"`
	DeviceID      string `json:"deviceId"`
}

type DirectMessageSeenAckValidator interface {
	Validate(p DirectChatSeenAckPayload) error
}
