package chatevent

import "github.com/matfa/api-gateway-websocket/internal/domain/chat"

// ChatTypingStartEvent is the wire payload broadcast on the
// CHAT_TYPING_START event. JSON tags use camelCase to match the
// cross-platform contract.
//
// SenderID is the resolved originator of the typing signal (currently
// the hardcoded placeholder; auth lands later). MessageType is always
// present on the wire — the inbound payload's optional field is
// defaulted to MessageTypeText by the use case before construction so
// every receiver sees a populated value.
//
// ChatType is intentionally NOT carried in the broadcast. The use
// case already gates on chat-type semantics before fan-out; receivers
// know the chat they share with the sender and do not need a
// round-trip type label.
type ChatTypingStartEvent struct {
	ChatID      string           `json:"chatId"`
	SenderID    string           `json:"senderId"`
	MessageType chat.MessageType `json:"messageType"`
}
