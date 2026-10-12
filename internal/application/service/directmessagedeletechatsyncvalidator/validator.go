// Package directmessagedeletechatsyncvalidator validates the inbound
// DIRECT_MESSAGE_DELETE_CHAT_SYNC payload. Pure function — no I/O,
// no context. Same shape as the project's other Validate(p) error
// validators: composes per-field violations with errors.Join.
//
// Field-path naming mirrors the delete-for-me sibling: "chatId" and
// "messages[N].field".
package directmessagedeletechatsyncvalidator

import (
	"errors"
	"fmt"

	"socket-gateway-service/internal/domain/chat/chatid"
	"socket-gateway-service/internal/domain/chat/directmessage"
	domainciphertext "socket-gateway-service/internal/domain/ciphertext"
	domainuuid "socket-gateway-service/internal/domain/uuid"
)

// Service is the canonical DirectMessageDeleteChatSyncValidator
// implementation. Stateless once constructed; safe for concurrent
// use.
type Service struct{}

// NewService wires the validator. No dependencies.
func NewService() *Service { return &Service{} }

// Validate enforces the structural contract: chatId length bounds,
// messages count within [Min, Max], per-item deviceId (UUIDv7) and
// ciphertext (base64).
//
// An empty (or null) messages list is valid. When the list exceeds the
// cap, the over-cap violation is recorded AND the loop still iterates
// so structural issues surface alongside the count error.
func (s *Service) Validate(p directmessage.DirectMessageDeleteChatSyncPayload) error {
	var errs []error

	if err := chatid.Validate(p.ChatID); err != nil {
		errs = append(errs, fmt.Errorf("chatId: %s", err.Error()))
	}

	if len(p.Messages) > directmessage.MaxDeleteChatSyncCiphertextsPerEvent {
		errs = append(errs, fmt.Errorf("messages: count exceeds maximum of %d", directmessage.MaxDeleteChatSyncCiphertextsPerEvent))
	}

	for i, item := range p.Messages {
		if item.DeviceID == "" {
			errs = append(errs, fmt.Errorf("messages[%d].deviceId: required", i))
		} else if !domainuuid.IsValidV7(item.DeviceID) {
			errs = append(errs, fmt.Errorf("messages[%d].deviceId: must be a valid uuidv7 (got %q)", i, item.DeviceID))
		}
		if err := domainciphertext.Validate(item.Ciphertext); err != nil {
			errs = append(errs, fmt.Errorf("messages[%d].ciphertext: %s", i, err.Error()))
		}
	}

	return errors.Join(errs...)
}

// Compile-time assertion: Service satisfies the domain interface.
var _ directmessage.DirectMessageDeleteChatSyncValidator = (*Service)(nil)
