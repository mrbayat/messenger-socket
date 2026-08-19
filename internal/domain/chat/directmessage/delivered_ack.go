package directmessage

import "context"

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
	ChatID             string  `json:"chatId"`
	LastDeliveredMsgID string  `json:"lastDeliveredMsgId"`
	UserID             string  `json:"userId"`
	DeviceID           string  `json:"deviceId"`
	Status             AckType `json:"status"`
}

type DeliveredConfirmDispatchInput struct {
	SenderID           string
	ReceiverUserID     string
	ReceiverDeviceID   string
	ChatID             string
	LastDeliveredMsgID string
	Status             AckType
}

type DirectMessageDeliveredConfirmDispatcher interface {
	Dispatch(ctx context.Context, in DeliveredConfirmDispatchInput) error
}

type DirectMessageDeliveredAckValidator interface {
	Validate(p DirectChatDeliveredAckPayload) error
}
