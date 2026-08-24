package chattypingend

import (
	"errors"
	"fmt"

	"socket-gateway-service/internal/domain/chat"
	"socket-gateway-service/internal/domain/chat/chatid"
	domainuuid "socket-gateway-service/internal/domain/uuid"
)

// Request is the CHAT_TYPING_END use case's strongly-typed input.
// Identical to ChatTypingStart's Request minus the MessageType field
// — stopping a typing indicator does not need a content kind.
type Request struct {
	ChatID     string        `json:"chatId"`
	ReceiverID string        `json:"receiverId,omitempty"`
	ChatType   chat.ChatType `json:"chatType"`
}

// Validate enforces the inbound shape. Same rules as CHAT_JOIN /
// CHAT_LEAVE: chatId length bounds, valid chatType, and receiverId
// as UUIDv7 for DIRECT chats.
func (r Request) Validate() error {
	var errs []error

	if err := chatid.Validate(r.ChatID); err != nil {
		errs = append(errs, fmt.Errorf("chatId: %s", err.Error()))
	}
	if !r.ChatType.IsValid() {
		errs = append(errs, chat.ErrInvalidChatType)
	}
	if r.ChatType == chat.ChatTypeDirect {
		if r.ReceiverID == "" {
			errs = append(errs, errors.New("receiverId: required"))
		} else if !domainuuid.IsValidV7(r.ReceiverID) {
			errs = append(errs, fmt.Errorf("receiverId: must be a valid uuidv7 (got %q)", r.ReceiverID))
		}
	}

	return errors.Join(errs...)
}
