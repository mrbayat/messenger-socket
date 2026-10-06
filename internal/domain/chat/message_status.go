package chat

// MessageStatus is the delivery state of a message on the wire.
// Values are uppercase and match the cross-platform contract
// bit-for-bit.
type MessageStatus string

const (
	MessageStatusSent      MessageStatus = "SENT"
	MessageStatusDelivered MessageStatus = "DELIVERED"
	MessageStatusRead      MessageStatus = "READ"
)

// IsValid reports whether s is one of the canonical values.
func (s MessageStatus) IsValid() bool {
	switch s {
	case MessageStatusSent, MessageStatusDelivered, MessageStatusRead:
		return true
	default:
		return false
	}
}
