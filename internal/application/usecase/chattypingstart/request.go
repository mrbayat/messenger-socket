package chattypingstart

import "github.com/matfa/api-gateway-websocket/internal/domain/chat"

// Request is the CHAT_TYPING_START use case's strongly-typed input.
// The Socket.IO handler decodes the inbound JSON payload into this
// shape; the use case Validates it before any I/O.
//
// MessageType is optional on the wire: an empty value means
// "default" and is normalised to MessageTypeText by Validate so the
// rest of the pipeline can assume a populated value. ReceiverID is
// only required for DIRECT chats — it is omitted for GROUP/CHANNEL.
type Request struct {
	ChatID      string           `json:"chatId"`
	ReceiverID  string           `json:"receiverId,omitempty"`
	ChatType    chat.ChatType    `json:"chatType"`
	MessageType chat.MessageType `json:"messageType,omitempty"`
}

// Validate enforces the inbound shape and applies the MessageType
// default in place. Returns chat-domain error sentinels so callers
// branch via errors.Is. Validate mutates the receiver so callers can
// trust r.MessageType is populated after a nil-return validate.
func (r *Request) Validate() error {
	if r.ChatID == "" {
		return chat.ErrEmptyChatID
	}
	if !r.ChatType.IsValid() {
		return chat.ErrInvalidChatType
	}
	if r.ChatType == chat.ChatTypeDirect && r.ReceiverID == "" {
		return chat.ErrEmptyReceiverID
	}
	r.MessageType = r.MessageType.OrDefault()
	if !r.MessageType.IsValid() {
		return chat.ErrInvalidMessageType
	}
	return nil
}
