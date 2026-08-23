package directmessagedeliveredackvalidator

import (
	"errors"
	"fmt"

	"socket-gateway-service/internal/domain/chat/directmessage"
	"socket-gateway-service/internal/domain/chat/chatid"
	domainuuid "socket-gateway-service/internal/domain/uuid"
)

type Service struct{}

func NewService() *Service { return &Service{} }

func (s *Service) Validate(p directmessage.DirectChatDeliveredAckPayload) error {
	var errs []error

	if err := chatid.Validate(p.ChatID); err != nil {
		errs = append(errs, fmt.Errorf("chatId: %s", err.Error()))
	}
	if p.SenderID == "" {
		errs = append(errs, errors.New("senderId: required"))
	} else if !domainuuid.IsValidV7(p.SenderID) {
		errs = append(errs, fmt.Errorf("senderId: must be a valid uuidv7 (got %q)", p.SenderID))
	}
	if p.LastDeliveredMsgID == "" {
		errs = append(errs, errors.New("lastDeliveredMsgId: required"))
	} else if !domainuuid.IsValidV7(p.LastDeliveredMsgID) {
		errs = append(errs, fmt.Errorf("lastDeliveredMsgId: must be a valid uuidv7 (got %q)", p.LastDeliveredMsgID))
	}

	return errors.Join(errs...)
}

var _ directmessage.DirectMessageDeliveredAckValidator = (*Service)(nil)
