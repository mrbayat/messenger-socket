package syncdevicebootstrapbatch

import (
	"errors"
	"fmt"
	"strings"

	"socket-gateway-service/internal/domain/chat"
	"socket-gateway-service/internal/domain/chat/chatid"
	domainciphertext "socket-gateway-service/internal/domain/ciphertext"
	"socket-gateway-service/internal/domain/validate"
)

// validate is the structural check of the inbound batch. The error is
// server-side only.
func (p batchPayload) validate() error {
	errs := []error{
		validate.UUIDv7("sessionId", strings.TrimSpace(p.SessionID)),
		validate.Required("targetDeviceId", strings.TrimSpace(p.TargetDeviceID)),
	}
	if p.BatchIndex == nil {
		errs = append(errs, errors.New("batchIndex: required"))
	} else if *p.BatchIndex < 0 {
		errs = append(errs, errors.New("batchIndex: must be non-negative"))
	}
	if p.ClientState != nil {
		if p.BatchIndex == nil || *p.BatchIndex != 1 {
			errs = append(errs, errors.New("clientState: only allowed on batchIndex 1"))
		}
		errs = append(errs, p.ClientState.validate("clientState"))
	}
	for i, c := range p.Conversations {
		errs = append(errs, c.validate(fmt.Sprintf("conversations[%d]", i)))
	}
	return errors.Join(errs...)
}

func (s clientState) validate(prefix string) error {
	if s.Folders == "" && s.LockState == "" {
		return fmt.Errorf("%s: at least one of folders or lockState is required", prefix)
	}
	var errs []error
	if s.Folders != "" {
		errs = append(errs, validate.Field(prefix+".folders", domainciphertext.Validate(s.Folders)))
	}
	if s.LockState != "" {
		errs = append(errs, validate.Field(prefix+".lockState", domainciphertext.Validate(s.LockState)))
	}
	return errors.Join(errs...)
}

func (c conversation) validate(prefix string) error {
	errs := []error{
		validate.Field(prefix+".conversationId", chatid.Validate(c.ConversationID)),
		validate.UUIDv7(prefix+".receiverUserId", c.ReceiverUserID),
	}
	if c.FolderIds != nil {
		if len(c.FolderIds) == 0 {
			errs = append(errs, fmt.Errorf("%s.folderIds: required and must be non-empty", prefix))
		} else {
			for i, id := range c.FolderIds {
				errs = append(errs, validate.UUIDv7(fmt.Sprintf("%s.folderIds[%d]", prefix, i), id))
			}
		}
	}
	if c.ReceiverUnreadMessage == nil {
		errs = append(errs, fmt.Errorf("%s.receiverUnreadMessage: required", prefix))
	} else if *c.ReceiverUnreadMessage < 0 {
		errs = append(errs, fmt.Errorf("%s.receiverUnreadMessage: must be non-negative", prefix))
	}
	for j, m := range c.Messages {
		errs = append(errs, m.validate(fmt.Sprintf("%s.messages[%d]", prefix, j)))
	}
	return errors.Join(errs...)
}

func (m batchMessage) validate(prefix string) error {
	errs := []error{validate.UUIDv7(prefix+".messageId", m.MessageID)}
	if m.MessageType == "" {
		errs = append(errs, fmt.Errorf("%s.messageType: required", prefix))
	} else if !chat.MessageType(m.MessageType).IsValid() {
		errs = append(errs, fmt.Errorf("%s.messageType: invalid-enum", prefix))
	}
	if m.MessageStatus != "" && !chat.MessageStatus(m.MessageStatus).IsValid() {
		errs = append(errs, fmt.Errorf("%s.messageStatus: invalid-enum", prefix))
	}
	if m.ReplyToMessageID != nil {
		errs = append(errs, validate.OptionalUUIDv7(prefix+".replyToMessageId", *m.ReplyToMessageID))
	}
	if m.IsOutgoing == nil {
		errs = append(errs, fmt.Errorf("%s.isOutgoing: required", prefix))
	}
	errs = append(errs, validate.Field(prefix+".ciphertext", domainciphertext.Validate(m.Ciphertext)))
	if m.Timestamp == nil {
		errs = append(errs, fmt.Errorf("%s.timestamp: required", prefix))
	}
	return errors.Join(errs...)
}
