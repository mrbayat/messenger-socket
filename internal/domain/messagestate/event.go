package messagestate

type SeenMessage struct {
	UserID        string `json:"userId"`
	ChatID        string `json:"chatId"`
	LastSeenMsgID string `json:"lastSeenMsgId"`
	DeviceID      string `json:"deviceId"`
}

type DeliveredMessage struct {
	UserID             string `json:"userId"`
	ChatID             string `json:"chatId"`
	LastDeliveredMsgID string `json:"lastDeliveredMsgId"`
	DeviceID           string `json:"deviceId"`
}
