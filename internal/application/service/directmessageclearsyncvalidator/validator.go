// Package directmessageclearsyncvalidator validates the inbound
// DIRECT_MESSAGE_CLEAR_SYNC payload. Pure function — no I/O, no
// context. Same shape as the project's other Validate(p) error
// validators: composes per-field violations with errors.Join and
// surfaces them as ONE error value the caller branches on as
// nil / non-nil.
//
// The returned error is for server-side observability only; the
// client receives the categorical BAD_REQUEST via
// SocketErrorResponder. Same security boundary as the other
// validators in this codebase.
package directmessageclearsyncvalidator

import (
	"errors"
	"fmt"

	"socket-gateway-service/internal/domain/chat/chatid"
	"socket-gateway-service/internal/domain/chat/directmessage"
)

// Service is the canonical DirectMessageClearSyncValidator
// implementation. Stateless once constructed; safe for concurrent
// use across goroutines.
type Service struct{}

// NewService wires the validator. No dependencies.
func NewService() *Service { return &Service{} }

// Validate enforces the structural contract: chatId length bounds.
func (s *Service) Validate(p directmessage.DirectMessageClearSyncPayload) error {
	var errs []error

	if err := chatid.Validate(p.ChatID); err != nil {
		errs = append(errs, fmt.Errorf("chatId: %s", err.Error()))
	}

	return errors.Join(errs...)
}

// Compile-time assertion: Service satisfies the domain interface.
var _ directmessage.DirectMessageClearSyncValidator = (*Service)(nil)
