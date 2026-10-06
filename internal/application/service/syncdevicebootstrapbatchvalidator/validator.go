package syncdevicebootstrapbatchvalidator

import (
	"errors"
	"fmt"
	"strings"

	"socket-gateway-service/internal/domain/chat"
	"socket-gateway-service/internal/domain/chat/chatid"
	domainciphertext "socket-gateway-service/internal/domain/ciphertext"
	domainuuid "socket-gateway-service/internal/domain/uuid"
)

type Payload struct {
	SessionID      string
	TargetDeviceID string
	BatchIndex     *int
	Conversations  []Conversation
}

type Conversation struct {
	ConversationID        string
	ReceiverUserID        string
	ReceiverDisplayName   string
	ReceiverUnreadMessage *int
	Messages              []Message
}

type Message struct {
	MessageID        string
	MessageType      string
	MessageStatus    string
	ReplyToMessageID *string
	IsForward        *bool
	IsOutgoing       *bool
	Ciphertext       string
	Timestamp        *int64
}

type Service struct{}

func NewService() *Service { return &Service{} }

func (Service) Validate(p Payload) error {
	var errs []error

	sessionID := strings.TrimSpace(p.SessionID)
	if sessionID == "" {
		errs = append(errs, errors.New("sessionId: required"))
	} else if !domainuuid.IsValidV7(sessionID) {
		errs = append(errs, fmt.Errorf("sessionId: must be a valid uuidv7 (got %q)", p.SessionID))
	}

	targetDeviceID := strings.TrimSpace(p.TargetDeviceID)
	if targetDeviceID == "" {
		errs = append(errs, errors.New("targetDeviceId: required"))
	}

	if p.BatchIndex == nil {
		errs = append(errs, errors.New("batchIndex: required"))
	} else if *p.BatchIndex < 0 {
		errs = append(errs, errors.New("batchIndex: must be non-negative"))
	}

	for i, c := range p.Conversations {
		if err := chatid.Validate(c.ConversationID); err != nil {
			errs = append(errs, fmt.Errorf("conversations[%d].conversationId: %s", i, err.Error()))
		}
		if c.ReceiverUserID == "" {
			errs = append(errs, fmt.Errorf("conversations[%d].receiverUserId: required", i))
		} else if !domainuuid.IsValidV7(c.ReceiverUserID) {
			errs = append(errs, fmt.Errorf("conversations[%d].receiverUserId: must be a valid uuidv7 (got %q)", i, c.ReceiverUserID))
		}
		if c.ReceiverUnreadMessage == nil {
			errs = append(errs, fmt.Errorf("conversations[%d].receiverUnreadMessage: required", i))
		} else if *c.ReceiverUnreadMessage < 0 {
			errs = append(errs, fmt.Errorf("conversations[%d].receiverUnreadMessage: must be non-negative", i))
		}
		for j, m := range c.Messages {
			prefix := fmt.Sprintf("conversations[%d].messages[%d]", i, j)
			if m.MessageID == "" {
				errs = append(errs, fmt.Errorf("%s.messageId: required", prefix))
			} else if !domainuuid.IsValidV7(m.MessageID) {
				errs = append(errs, fmt.Errorf("%s.messageId: must be a valid uuidv7 (got %q)", prefix, m.MessageID))
			}
			if m.MessageType == "" {
				errs = append(errs, fmt.Errorf("%s.messageType: required", prefix))
			} else if !chat.MessageType(m.MessageType).IsValid() {
				errs = append(errs, fmt.Errorf("%s.messageType: invalid-enum", prefix))
			}
			if m.MessageStatus != "" && !chat.MessageStatus(m.MessageStatus).IsValid() {
				errs = append(errs, fmt.Errorf("%s.messageStatus: invalid-enum", prefix))
			}
			if m.ReplyToMessageID != nil && *m.ReplyToMessageID != "" && !domainuuid.IsValidV7(*m.ReplyToMessageID) {
				errs = append(errs, fmt.Errorf("%s.replyToMessageId: must be a valid uuidv7 (got %q)", prefix, *m.ReplyToMessageID))
			}
			if m.IsForward == nil {
				errs = append(errs, fmt.Errorf("%s.isForward: required", prefix))
			}
			if m.IsOutgoing == nil {
				errs = append(errs, fmt.Errorf("%s.isOutgoing: required", prefix))
			}
			if err := domainciphertext.Validate(m.Ciphertext); err != nil {
				errs = append(errs, fmt.Errorf("%s.ciphertext: %s", prefix, err.Error()))
			}
			if m.Timestamp == nil {
				errs = append(errs, fmt.Errorf("%s.timestamp: required", prefix))
			}
		}
	}

	return errors.Join(errs...)
}
