// Package directmessagedeleteforeveryonesyncvalidator validates the
// inbound DIRECT_MESSAGE_DELETE_FOR_EVERYONE_SYNC payload. Pure
// function — no I/O, no context. Same shape as the project's other
// Validate(p) error validators: composes per-field violations with
// errors.Join and surfaces them as ONE error value the caller
// branches on as nil / non-nil.
//
// The returned error is for server-side observability only; the
// client receives the categorical BAD_REQUEST via
// SocketErrorResponder. Same security boundary as the other
// validators in this codebase.
package directmessagedeleteforeveryonesyncvalidator

import (
	"errors"
	"fmt"

	"socket-gateway-service/internal/domain/chat/directmessage"
	"socket-gateway-service/internal/domain/chat/chatid"
	domainciphertext "socket-gateway-service/internal/domain/ciphertext"
	domainuuid "socket-gateway-service/internal/domain/uuid"
)

// Service is the canonical DirectMessageDeleteForEveryoneSyncValidator
// implementation. Stateless once constructed; safe for concurrent
// use across goroutines.
type Service struct{}

// NewService wires the validator. No dependencies.
func NewService() *Service { return &Service{} }

// Validate enforces the structural contract: chatId length bounds,
// receiverId as UUIDv7, messages within [Min, Max], per-item
// deviceId (UUIDv7) and ciphertext (base64). IsSenderCompanion is a
// bool — both values are valid; no per-field check.
func (s *Service) Validate(p directmessage.DirectMessageDeleteForEveryoneSyncPayload) error {
	var errs []error

	if err := chatid.Validate(p.ChatID); err != nil {
		errs = append(errs, fmt.Errorf("chatId: %s", err.Error()))
	}
	if p.ReceiverID == "" {
		errs = append(errs, errors.New("receiverId: required"))
	} else if !domainuuid.IsValidV7(p.ReceiverID) {
		errs = append(errs, fmt.Errorf("receiverId: must be a valid uuidv7 (got %q)", p.ReceiverID))
	}

	if len(p.Messages) < directmessage.MinDeleteForEveryoneMessagesPerEvent {
		errs = append(errs, errors.New("messages: required and must be non-empty"))
		return errors.Join(errs...)
	}

	if len(p.Messages) > directmessage.MaxDeleteForEveryoneMessagesPerEvent {
		errs = append(errs, fmt.Errorf("messages: count exceeds maximum of %d", directmessage.MaxDeleteForEveryoneMessagesPerEvent))
	}

	for i, m := range p.Messages {
		if m.DeviceID == "" {
			errs = append(errs, fmt.Errorf("messages[%d].deviceId: required", i))
		} else if !domainuuid.IsValidV7(m.DeviceID) {
			errs = append(errs, fmt.Errorf("messages[%d].deviceId: must be a valid uuidv7 (got %q)", i, m.DeviceID))
		}
		if err := domainciphertext.Validate(m.Ciphertext); err != nil {
			errs = append(errs, fmt.Errorf("messages[%d].ciphertext: %s", i, err.Error()))
		}
	}

	return errors.Join(errs...)
}

// Compile-time assertion: Service satisfies the domain interface.
var _ directmessage.DirectMessageDeleteForEveryoneSyncValidator = (*Service)(nil)
