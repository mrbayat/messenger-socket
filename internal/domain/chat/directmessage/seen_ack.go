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

type DirectMessageSeenAckValidator interface {
	Validate(p DirectChatSeenAckPayload) error
}
