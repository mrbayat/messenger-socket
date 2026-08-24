package chatleave

import (
	"errors"
	"fmt"

	"socket-gateway-service/internal/domain/chat"
	"socket-gateway-service/internal/domain/chat/chatid"
	domainuuid "socket-gateway-service/internal/domain/uuid"
)

// Request is the CHAT_LEAVE use case's strongly-typed input. The
// Socket.IO handler decodes the inbound JSON payload into this shape;
// the use case Validates it before any I/O.
//
// JSON tags use camelCase to match the cross-platform contract. Field
// validation mirrors CHAT_JOIN: chatId length bounds, valid chatType,
// and receiverId as UUIDv7 for DIRECT chats.
type Request struct {
	ChatID     string        `json:"chatId"`
	ReceiverID string        `json:"receiverId"`
	ChatType   chat.ChatType `json:"chatType"`
}

// Validate enforces the inbound shape. Composes all field violations
// via errors.Join so server-side diagnostics see every issue at once.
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
