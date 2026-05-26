// Package directmessageseenackvalidator validates the inbound
// DIRECT_MESSAGE_SEEN_ACK payload. Pure function — no I/O, no
// context. Same shape and same security boundary as the DELIVERED
// validator: composes per-field violations with errors.Join and
// surfaces them as ONE error value the caller branches on as
// nil / non-nil.
//
// The returned error is for server-side observability only; the
// client receives the categorical BAD_REQUEST via
// SocketErrorResponder.
package directmessageseenackvalidator

import (
	"errors"

	"socket-gateway-service/internal/domain/chat/directmessage"
)

// Service is the canonical DirectMessageSeenAckValidator
// implementation. Stateless once constructed; safe for concurrent
// use.
type Service struct{}

// NewService wires the validator. No dependencies.
func NewService() *Service { return &Service{} }

// Validate runs the single-layer structural check. All three
// fields are required and non-empty.
func (s *Service) Validate(p directmessage.DirectChatSeenAckPayload) error {
	var errs []error
	if p.ChatID == "" {
		errs = append(errs, errors.New("chatId: required"))
	}
	if p.SenderID == "" {
		errs = append(errs, errors.New("senderId: required"))
	}
	if p.MessageID == "" {
		errs = append(errs, errors.New("messageId: required"))
	}
	return errors.Join(errs...)
}

// Compile-time assertion: Service satisfies the domain interface.
var _ directmessage.DirectMessageSeenAckValidator = (*Service)(nil)
