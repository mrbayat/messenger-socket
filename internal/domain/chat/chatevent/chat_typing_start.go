package chatevent

import "socket-gateway-service/internal/domain/chat"

// ChatTypingStartEvent is the wire payload broadcast on the
// CHAT_TYPING_START event. JSON tags use camelCase to match the
// cross-platform contract.
//
// SenderID is the resolved originator of the typing signal.
// MessageType is always present on the wire — the inbound payload's
// optional field is defaulted to MessageTypeText by the use case
// before construction so every receiver sees a populated value.
// ChatType is echoed from the inbound request so receivers can
// disambiguate DIRECT / GROUP / CHANNEL without a local lookup.
type ChatTypingStartEvent struct {
	ChatID      string           `json:"chatId"`
	SenderID    string           `json:"senderId"`
	ChatType    chat.ChatType    `json:"chatType"`
	MessageType chat.MessageType `json:"messageType"`
}
