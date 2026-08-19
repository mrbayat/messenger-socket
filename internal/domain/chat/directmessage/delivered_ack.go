package directmessage

type AckType string

const (
	AckTypeDelivered AckType = "DELIVERED"
	AckTypeSeen      AckType = "SEEN"
)

type DirectChatDeliveredAckPayload struct {
	ChatID             string `json:"chatId"`
	SenderID           string `json:"senderId"`
	LastDeliveredMsgID string `json:"lastDeliveredMsgId"`
}

type DirectMessageDeliveredAckEcho struct {
	ChatID             string `json:"chatId"`
	LastDeliveredMsgID string `json:"lastDeliveredMsgId"`
}

type DirectMessageDeliveredConfirmEvent struct {
	ChatID             string `json:"chatId"`
	LastDeliveredMsgID string `json:"lastDeliveredMsgId"`
}

type DirectMessageDeliveredAckValidator interface {
	Validate(p DirectChatDeliveredAckPayload) error
}
