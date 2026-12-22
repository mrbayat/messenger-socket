package syncdevicebootstrapbatch

import (
	"errors"
	"fmt"
	"math"
	"strings"

	"socket-gateway-service/internal/domain/chat"
	"socket-gateway-service/internal/domain/chat/chatid"
	domainciphertext "socket-gateway-service/internal/domain/ciphertext"
	"socket-gateway-service/internal/domain/validate"
)

// This file is the structural check of the inbound batch: one function
// per level (payload → conversation → message), each walking its fields
// in wire order. Rules every chat type shares are written out here;
// wherever DIRECT and GROUP differ the code asks the conversation's
// chatRules (rules.go) instead of branching on the chat type.
//
// Errors are server-side only (logged, never sent to the client).

// validate checks the batch envelope, then every conversation.
func (p batchPayload) validate() error {
	errs := []error{
		validate.UUIDv7("sessionId", strings.TrimSpace(p.SessionID)),
		validate.Required("targetDeviceId", strings.TrimSpace(p.TargetDeviceID)),
	}

	// batchIndex: required, non-negative, fits the service's int32.
	switch {
	case p.BatchIndex == nil:
		errs = append(errs, errors.New("batchIndex: required"))
	case *p.BatchIndex < 0:
		errs = append(errs, errors.New("batchIndex: must be non-negative"))
	case int64(*p.BatchIndex) > math.MaxInt32:
		errs = append(errs, errors.New("batchIndex: exceeds int32"))
	}

	// clientState: optional, first batch only.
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

// validate checks the client state: lockState is optional, and when
// non-empty must be valid standard base64.
func (s clientState) validate(prefix string) error {
	if s.LockState == "" {
		return nil
	}
	return validate.Field(prefix+".lockState", domainciphertext.Validate(s.LockState))
}

// validate checks one conversation and its messages.
//
// A conversation whose chat type is not accepted is reported as
// chatType: invalid-enum; the checks that need a rule set (receiver
// fields, messages) cannot run for it, the shared ones still do.
func (c conversation) validate(prefix string) error {
	rules, known := c.rules()

	errs := []error{
		validate.Field(prefix+".conversationId", chatid.Validate(c.ConversationID)),
	}

	if known {
		// receiverUserId: UUIDv7; may be left out only if the chat type
		// says so.
		if rules.receiverUserID == required || c.ReceiverUserID != "" {
			errs = append(errs, validate.UUIDv7(prefix+".receiverUserId", c.ReceiverUserID))
		}
		if rules.receiverUnreadMessage == required && c.ReceiverUnreadMessage == nil {
			errs = append(errs, fmt.Errorf("%s.receiverUnreadMessage: required", prefix))
		}
	} else {
		errs = append(errs, fmt.Errorf("%s.chatType: invalid-enum", prefix))
	}

	// folderIds: optional; when sent, a non-empty list of UUIDv7.
	if c.FolderIds != nil {
		if len(c.FolderIds) == 0 {
			errs = append(errs, fmt.Errorf("%s.folderIds: required and must be non-empty", prefix))
		}
		for i, id := range c.FolderIds {
			errs = append(errs, validate.UUIDv7(fmt.Sprintf("%s.folderIds[%d]", prefix, i), id))
		}
	}

	// receiverUnreadMessage: never negative, whoever sends it.
	if c.ReceiverUnreadMessage != nil && *c.ReceiverUnreadMessage < 0 {
		errs = append(errs, fmt.Errorf("%s.receiverUnreadMessage: must be non-negative", prefix))
	}

	if known {
		for j, m := range c.Messages {
			errs = append(errs, m.validate(fmt.Sprintf("%s.messages[%d]", prefix, j), rules))
		}
	}
	return errors.Join(errs...)
}

// validate checks one message against the rules of its conversation's
// chat type.
func (m batchMessage) validate(prefix string, rules chatRules) error {
	var errs []error

	// messageId: required, in the chat type's id scheme.
	errs = append(errs, rules.messageID.check(prefix+".messageId", m.MessageID))

	// messageType: required, one of the chat type's values.
	switch {
	case m.MessageType == "":
		errs = append(errs, fmt.Errorf("%s.messageType: required", prefix))
	case !rules.messageType(string(m.MessageType)):
		errs = append(errs, fmt.Errorf("%s.messageType: invalid-enum", prefix))
	}

	// systemPayload: per the chat type's policy.
	errs = append(errs, rules.systemPayload.check(prefix+".systemPayload", m))

	// messageStatus: optional; SENT / DELIVERED / READ when sent.
	if m.MessageStatus != "" && !chat.MessageStatus(m.MessageStatus).IsValid() {
		errs = append(errs, fmt.Errorf("%s.messageStatus: invalid-enum", prefix))
	}

	// replyToMessageId: optional; same id scheme as messageId.
	if m.ReplyToMessageID != nil {
		errs = append(errs, rules.messageID.checkOptional(prefix+".replyToMessageId", *m.ReplyToMessageID))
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
