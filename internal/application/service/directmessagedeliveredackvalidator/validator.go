// Package directmessagedeliveredackvalidator validates the inbound
// DIRECT_MESSAGE_DELIVERED_ACK payload. Pure function — no I/O, no
// context. Same shape as the project's other Validate(p) error
// validators: composes per-field violations with errors.Join and
// surfaces them as ONE error value the caller branches on as
// nil / non-nil.
//
// The returned error is for server-side observability only; the
// client receives the categorical BAD_REQUEST via
// SocketErrorResponder. Same security boundary as the
// DIRECT_MESSAGE_SEND validator.
package directmessagedeliveredackvalidator

import (
	"errors"

	"github.com/matfa/api-gateway-websocket/internal/domain/chat/directmessage"
)

// Service is the canonical DirectMessageDeliveredAckValidator
// implementation. Stateless once constructed; safe for concurrent
// use.
type Service struct{}

// NewService wires the validator. No dependencies.
func NewService() *Service { return &Service{} }

// Validate runs the single-layer structural check. All four fields
// are required; Bucket == 0 is treated as "missing" by the same
// convention as the DIRECT_MESSAGE_SEND validator (a real bucket
// is always > 0 for any timestamp after 1970).
func (s *Service) Validate(p directmessage.DirectChatDeliveredAckPayload) error {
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
	if p.Bucket == 0 {
		errs = append(errs, errors.New("bucket: required"))
	}
	return errors.Join(errs...)
}

// Compile-time assertion: Service satisfies the domain interface.
var _ directmessage.DirectMessageDeliveredAckValidator = (*Service)(nil)
