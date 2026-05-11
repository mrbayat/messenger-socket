package chattypingend

import "github.com/matfa/api-gateway-websocket/internal/domain/chat"

// Request is the CHAT_TYPING_END use case's strongly-typed input.
// Identical to ChatTypingStart's Request minus the MessageType field
// — stopping a typing indicator does not need a content kind.
type Request struct {
	ChatID     string        `json:"chatId"`
	ReceiverID string        `json:"receiverId,omitempty"`
	ChatType   chat.ChatType `json:"chatType"`
}

// Validate enforces the inbound shape. Same chatID / chatType /
// (optional) receiverID rules as ChatTypingStart; intentionally
// duplicated rather than abstracted because each event's Request is
// a wire-contract DTO that should evolve on its own schedule.
func (r Request) Validate() error {
	if r.ChatID == "" {
		return chat.ErrEmptyChatID
	}
	if !r.ChatType.IsValid() {
		return chat.ErrInvalidChatType
	}
	if r.ChatType == chat.ChatTypeDirect && r.ReceiverID == "" {
		return chat.ErrEmptyReceiverID
	}
	return nil
}
