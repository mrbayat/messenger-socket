package directmessageseenackvalidator

import (
	"errors"
	"fmt"

	"socket-gateway-service/internal/domain/chat/directmessage"
	"socket-gateway-service/internal/domain/chat/chatid"
	domainuuid "socket-gateway-service/internal/domain/uuid"
)

type Service struct{}

func NewService() *Service { return &Service{} }

func (s *Service) Validate(p directmessage.DirectChatSeenAckPayload) error {
	var errs []error

	if err := chatid.Validate(p.ChatID); err != nil {
		errs = append(errs, fmt.Errorf("chatId: %s", err.Error()))
	}
	if p.SenderID == "" {
		errs = append(errs, errors.New("senderId: required"))
	} else if !domainuuid.IsValidV7(p.SenderID) {
		errs = append(errs, fmt.Errorf("senderId: must be a valid uuidv7 (got %q)", p.SenderID))
	}
	if p.LastSeenMsgID == "" {
		errs = append(errs, errors.New("lastSeenMsgId: required"))
	} else if !domainuuid.IsValidV7(p.LastSeenMsgID) {
		errs = append(errs, fmt.Errorf("lastSeenMsgId: must be a valid uuidv7 (got %q)", p.LastSeenMsgID))
	}

	return errors.Join(errs...)
}

var _ directmessage.DirectMessageSeenAckValidator = (*Service)(nil)
