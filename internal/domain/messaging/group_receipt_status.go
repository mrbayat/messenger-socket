package messaging

// ActionGroupMessageReceiptStatus is published on TopicGroupEvents
// (alongside lifecycle actions). Delivered vs read is discriminated by
// ReceiptStatusData.Status, not by a second action.
const ActionGroupMessageReceiptStatus = "group.message.receipt_status"

// Receipt tick values published by group-messaging-service.
// 0 (SENT) is never published on this topic.
const (
	ReceiptStatusDelivered uint8 = 1
	ReceiptStatusRead      uint8 = 2
)

// ReceiptStatusData is the inbound data block for
// ActionGroupMessageReceiptStatus. Field names match the producer
// contract bit-for-bit (EncodeReceiptStatusEvent).
type ReceiptStatusData struct {
	GroupID                string `json:"groupId"`
	MessageID              string `json:"messageId"`
	SenderUserID           string `json:"senderUserId"`
	Status                 uint8  `json:"status"`
	ExpectedRecipientCount int    `json:"expectedRecipientCount"`
}

// IsKnownReceiptStatus reports whether status is a publishable tick
// (delivered or read). Unknown values are poison and must be acked.
func IsKnownReceiptStatus(status uint8) bool {
	return status == ReceiptStatusDelivered || status == ReceiptStatusRead
}
