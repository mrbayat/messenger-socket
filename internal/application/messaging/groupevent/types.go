package groupevent

import "time"

// receiptLivePayload is the outbound `data` block of the
// group:message:receipt:sync frame pushed to the message SENDER's
// live sessions when a group.message.receipt_status Kafka action
// lands. On the wire: lowerCamelCase, matching every other outbound
// contract.
type receiptLivePayload struct {
	GroupID                string    `json:"groupId"`
	MessageID              string    `json:"messageId"`
	Status                 uint8     `json:"status"`
	ExpectedRecipientCount int       `json:"expectedRecipientCount"`
	Timestamp              time.Time `json:"timestamp"`
}
