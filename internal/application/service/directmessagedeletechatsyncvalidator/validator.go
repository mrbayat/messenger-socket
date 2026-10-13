// Package directmessagedeletechatsyncvalidator validates the inbound
// DIRECT_MESSAGE_DELETE_CHAT_SYNC payload. Pure function — no I/O,
// no context. Same shape as the project's other Validate(p) error
// validators: composes per-field violations with errors.Join.
package directmessagedeletechatsyncvalidator

import (
	"errors"
	"fmt"

	"socket-gateway-service/internal/domain/chat/chatid"
	"socket-gateway-service/internal/domain/chat/directmessage"
)

// Service is the canonical DirectMessageDeleteChatSyncValidator
// implementation. Stateless once constructed; safe for concurrent
// use.
type Service struct{}

// NewService wires the validator. No dependencies.
func NewService() *Service { return &Service{} }

// Validate enforces the structural contract: chatId length bounds.
func (s *Service) Validate(p directmessage.DirectMessageDeleteChatSyncPayload) error {
	var errs []error

	if err := chatid.Validate(p.ChatID); err != nil {
		errs = append(errs, fmt.Errorf("chatId: %s", err.Error()))
	}

	return errors.Join(errs...)
}

// Compile-time assertion: Service satisfies the domain interface.
var _ directmessage.DirectMessageDeleteChatSyncValidator = (*Service)(nil)
