package messaging

import (
	"encoding/json"
	"fmt"
	"time"
)

// ActionGroupMessageReceiptStatus is the sole action on
// TopicGroupMessaging. Delivered vs read is discriminated by
// ReceiptStatusData.Status, not by a second action.
const ActionGroupMessageReceiptStatus = "group.message.receipt_status"

// Receipt tick values published by group-messaging-service.
// 0 (SENT) is never published on this topic.
const (
	ReceiptStatusDelivered uint8 = 1
	ReceiptStatusRead      uint8 = 2
)

// ReceiptStatusEnvelope is the GMS produce shape on TopicGroupMessaging.
// Not a full KafkaEnvelope — only action, data, and timestamp.
type ReceiptStatusEnvelope struct {
	Action    string            `json:"action"`
	Data      ReceiptStatusData `json:"data"`
	Timestamp time.Time         `json:"timestamp"`
}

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

// DecodeReceiptStatusEnvelope unmarshals the GMS receipt envelope.
// Prefer over DecodeEnvelope so the contract stays explicit and does
// not depend on optional id/metadata fields.
func DecodeReceiptStatusEnvelope(raw []byte) (ReceiptStatusEnvelope, error) {
	var env ReceiptStatusEnvelope
	if err := json.Unmarshal(raw, &env); err != nil {
		return env, fmt.Errorf("messaging: decode receipt status envelope: %w", err)
	}
	return env, nil
}

// IsKnownReceiptStatus reports whether status is a publishable tick
// (delivered or read). Unknown values are poison and must be acked.
func IsKnownReceiptStatus(status uint8) bool {
	return status == ReceiptStatusDelivered || status == ReceiptStatusRead
}
