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
	} else if int64(*p.BatchIndex) > math.MaxInt32 {
		errs = append(errs, errors.New("batchIndex: exceeds int32"))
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
	if s.LockState == "" {
		return nil
	}
	return validate.Field(prefix+".lockState", domainciphertext.Validate(s.LockState))
}

// validate checks one conversation. chatType drives the per-type rules:
// missing / empty chatType defaults to DIRECT; only DIRECT and GROUP
// are accepted. DIRECT requires receiverUserId (UUIDv7) and
// receiverUnreadMessage (non-negative); for GROUP both are optional —
// receiverUserId is still UUIDv7-checked when sent non-empty, and
// receiverUnreadMessage still must be non-negative when sent.
func (c conversation) validate(prefix string) error {
	errs := []error{
		validate.Field(prefix+".conversationId", chatid.Validate(c.ConversationID)),
	}
	chatType := c.chatTypeOrDefault()
	switch chatType {
	case chat.ChatTypeDirect:
		errs = append(errs, validate.UUIDv7(prefix+".receiverUserId", c.ReceiverUserID))
		if c.ReceiverUnreadMessage == nil {
			errs = append(errs, fmt.Errorf("%s.receiverUnreadMessage: required", prefix))
		}
	case chat.ChatTypeGroup:
		if c.ReceiverUserID != "" {
			errs = append(errs, validate.UUIDv7(prefix+".receiverUserId", c.ReceiverUserID))
		}
	default:
		errs = append(errs, fmt.Errorf("%s.chatType: invalid-enum", prefix))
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
	if c.ReceiverUnreadMessage != nil && *c.ReceiverUnreadMessage < 0 {
		errs = append(errs, fmt.Errorf("%s.receiverUnreadMessage: must be non-negative", prefix))
	}
	for j, m := range c.Messages {
		errs = append(errs, m.validate(fmt.Sprintf("%s.messages[%d]", prefix, j), chatType))
	}
	return errors.Join(errs...)
}

// validate checks one message against the enclosing conversation's
// effective chatType: DIRECT messageType is a chat.MessageType word;
// GROUP messageType is a chat.GroupMessageKind code (1..4, number or
// string on the wire). systemPayload is optional and GROUP-only: on
// GROUP it may be omitted or an explicit null (both mean "none"), and
// otherwise must be a JSON object; on any other chat type it is not an
// error — it is simply not processed (the handler strips it before
// forwarding). Message ids follow the chat type's id scheme: GROUP
// messages are identified by TIMEUUID (UUID v1, assigned by the group
// messaging service), DIRECT messages by UUIDv7 — this applies to
// messageId and to replyToMessageId, which points at a message of the
// same conversation.
func (m batchMessage) validate(prefix string, chatType chat.ChatType) error {
	messageID, optionalMessageID := validate.UUIDv7, validate.OptionalUUIDv7
	if chatType == chat.ChatTypeGroup {
		messageID, optionalMessageID = validate.TIMEUUID, validate.OptionalTIMEUUID
	}
	errs := []error{messageID(prefix+".messageId", m.MessageID)}
	switch {
	case m.MessageType == "":
		errs = append(errs, fmt.Errorf("%s.messageType: required", prefix))
	case chatType == chat.ChatTypeGroup:
		if !chat.GroupMessageKind(m.MessageType).IsValid() {
			errs = append(errs, fmt.Errorf("%s.messageType: invalid-enum", prefix))
		}
	default:
		if !chat.MessageType(m.MessageType).IsValid() {
			errs = append(errs, fmt.Errorf("%s.messageType: invalid-enum", prefix))
		}
	}
	if chatType == chat.ChatTypeGroup && len(m.SystemPayload) > 0 &&
		!isJSONNull(m.SystemPayload) && !isJSONObject(m.SystemPayload) {
		errs = append(errs, fmt.Errorf("%s.systemPayload: must be an object", prefix))
	}
	if m.MessageStatus != "" && !chat.MessageStatus(m.MessageStatus).IsValid() {
		errs = append(errs, fmt.Errorf("%s.messageStatus: invalid-enum", prefix))
	}
	if m.ReplyToMessageID != nil {
		errs = append(errs, optionalMessageID(prefix+".replyToMessageId", *m.ReplyToMessageID))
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
