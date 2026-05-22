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
)

// Service is the canonical DirectMessageDeleteForEveryoneSyncValidator
// implementation. Stateless once constructed; safe for concurrent
// use across goroutines.
type Service struct{}

// NewService wires the validator. No dependencies.
func NewService() *Service { return &Service{} }

// Validate enforces the structural contract: chatId non-empty,
// receiverId non-empty, messages within the [Min, Max] count window,
// per-item deviceId and ciphertext non-empty. IsSenderCompanion is
// a bool — both values are valid; no per-field check.
//
// Layer runs to completion so server-side diagnostics see every
// violation at once. When the messages slice is empty, structural
// per-item checks are skipped (nothing to iterate); when it exceeds
// the cap, the over-cap violation is recorded AND the loop still
// iterates so structural issues surface alongside the count error.
func (s *Service) Validate(p directmessage.DirectMessageDeleteForEveryoneSyncPayload) error {
	var errs []error

	if p.ChatID == "" {
		errs = append(errs, errors.New("chatId: required"))
	}
	if p.ReceiverID == "" {
		errs = append(errs, errors.New("receiverId: required"))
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
		}
		if m.Ciphertext == "" {
			errs = append(errs, fmt.Errorf("messages[%d].ciphertext: required", i))
		}
	}

	return errors.Join(errs...)
}

// Compile-time assertion: Service satisfies the domain interface.
var _ directmessage.DirectMessageDeleteForEveryoneSyncValidator = (*Service)(nil)
