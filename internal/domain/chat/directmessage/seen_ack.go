package directmessage

import "context"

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

type SeenDispatchInput struct {
	SenderID         string
	ReceiverDeviceID string
	ChatID           string
	LastSeenMsgID    string
}

type DirectMessageSeenDispatcher interface {
	Dispatch(ctx context.Context, in SeenDispatchInput) error
}

type DirectMessageSeenAckValidator interface {
	Validate(p DirectChatSeenAckPayload) error
}
