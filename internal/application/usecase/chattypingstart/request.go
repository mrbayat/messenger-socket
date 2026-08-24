package chattypingstart

import (
	"errors"
	"fmt"

	"socket-gateway-service/internal/domain/chat"
	"socket-gateway-service/internal/domain/chat/chatid"
	domainuuid "socket-gateway-service/internal/domain/uuid"
)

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

// Validate enforces the inbound shape, applies the MessageType
// default in place, and composes all violations via errors.Join.
// Validate mutates the receiver so callers can trust r.MessageType is
// populated after a nil-return validate.
func (r *Request) Validate() error {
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

	r.MessageType = r.MessageType.OrDefault()
	if !r.MessageType.IsValid() {
		errs = append(errs, chat.ErrInvalidMessageType)
	}

	return errors.Join(errs...)
}
