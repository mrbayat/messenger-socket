package chatjoin

import "github.com/matfa/api-gateway-websocket/internal/domain/chat"

// Request is the use case's strongly-typed input. The Socket.IO
// handler decodes the inbound JSON payload into this shape; the use
// case Validates it before any I/O.
//
// JSON tags use camelCase to match the cross-platform contract — the
// handler unmarshals the raw event payload into this struct directly.
//
// "DTO-shaped" types live in the use case package, not in the
// interfaces layer: the use case IS the consumer, and Onion says
// application code can't depend on interfaces-layer types.
type Request struct {
	ChatID     string        `json:"chatId"`
	ChatType   chat.ChatType `json:"chatType"`
	ReceiverID string        `json:"receiverId"`
}

// Validate enforces the inbound shape. Returns chat-domain error
// sentinels so the handler / use case can branch on them via
// errors.Is.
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
