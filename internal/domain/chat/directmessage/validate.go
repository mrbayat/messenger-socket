package directmessage

import (
	"errors"

	"socket-gateway-service/internal/domain/chat/chatid"
	"socket-gateway-service/internal/domain/validate"
)

// Structural validation of the inbound direct-chat payloads (everything
// except DIRECT_MESSAGE_SEND, which goes through the strategy-based
// DirectMessageSendValidator). Each Validate is pure and returns nil or
// every violation joined with errors.Join; the text never reaches the
// client.

func validateChatID(id string) error {
	return validate.Field("chatId", chatid.Validate(id))
}

func (p DirectMessageClearSyncPayload) Validate() error {
	return validateChatID(p.ChatID)
}

func (p DirectMessageDeleteChatSyncPayload) Validate() error {
	return validateChatID(p.ChatID)
}

func (p DirectChatDeliveredAckPayload) Validate() error {
	return errors.Join(
		validateChatID(p.ChatID),
		validate.UUIDv7("senderId", p.SenderID),
		validate.UUIDv7("lastDeliveredMsgId", p.LastDeliveredMsgID),
	)
}

func (p DirectChatSeenAckPayload) Validate() error {
	return errors.Join(
		validateChatID(p.ChatID),
		validate.UUIDv7("senderId", p.SenderID),
		validate.UUIDv7("lastSeenMsgId", p.LastSeenMsgID),
	)
}

func (p DirectMessageDeleteForMeSyncPayload) Validate() error {
	return errors.Join(
		validateChatID(p.ChatID),
		validate.DeviceCiphertexts("messages", len(p.Messages), MinDeleteForMeMessagesPerEvent, MaxDeleteForMeMessagesPerEvent,
			func(i int) (string, string) { return p.Messages[i].DeviceID, p.Messages[i].Ciphertext }),
	)
}

func (p DirectMessageDeleteForEveryoneSyncPayload) Validate() error {
	return errors.Join(
		validateChatID(p.ChatID),
		validate.UUIDv7("receiverId", p.ReceiverID),
		validate.DeviceCiphertexts("messages", len(p.Messages), MinDeleteForEveryoneMessagesPerEvent, MaxDeleteForEveryoneMessagesPerEvent,
			func(i int) (string, string) { return p.Messages[i].DeviceID, p.Messages[i].Ciphertext }),
	)
}

// Validate checks the identifiers first and the envelopes only when
// they pass.
func (p EditDirectChatMessagePayload) Validate() error {
	if err := errors.Join(
		validate.UUIDv7("messageId", p.MessageID),
		validateChatID(p.ChatID),
		validate.UUIDv7("receiverUserId", p.ReceiverUserID),
	); err != nil {
		return err
	}
	return validate.DeviceCiphertexts("envelopes", len(p.Envelopes), MinEnvelopesPerMessage, MaxEnvelopesPerMessage,
		func(i int) (string, string) { return p.Envelopes[i].DeviceID, p.Envelopes[i].Ciphertext })
}

func (p PinChatMessagePayload) Validate() error {
	return errors.Join(
		validateChatID(p.ChatID),
		validate.UUIDv7("messageId", p.MessageID),
		validate.UUIDv7("receiverUserId", p.ReceiverUserID),
	)
}

func (p UnpinChatMessagePayload) Validate() error {
	return errors.Join(
		validateChatID(p.ChatID),
		validate.UUIDv7("messageId", p.MessageID),
		validate.OptionalUUIDv7("receiverUserId", p.ReceiverUserID),
	)
}
