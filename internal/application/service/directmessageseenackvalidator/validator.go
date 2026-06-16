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
	"fmt"

	"socket-gateway-service/internal/domain/chat/directmessage"
)

// MaxBatchSize caps how many messageIds one DIRECT_MESSAGE_SEEN_ACK
// may carry. The batch becomes a single Lua loop server-side (one
// HSETNX per field) that blocks the Redis event loop for its duration,
// and the script passes `fresh` ids to HEXPIRE via unpack — both want
// a bounded count. 256 matches the DELIVERED validator's cap and is
// comfortably within Lua stack limits. Over-cap batches are rejected
// (BAD_REQUEST) rather than chunked, keeping the handler a single
// round-trip with a naturally-ordered mask.
const MaxBatchSize = 256

// Service is the canonical DirectMessageSeenAckValidator
// implementation. Stateless once constructed; safe for concurrent
// use.
type Service struct{}

// NewService wires the validator. No dependencies.
func NewService() *Service { return &Service{} }

// Validate runs the structural check for the BATCH payload. ChatID and
// SenderID are required; MessageIDs must be non-empty, within the
// batch cap, and contain no empty/blank ids. Per-field detail is
// composed via errors.Join for server-side observability ONLY — the
// caller maps any non-nil error to the categorical BAD_REQUEST.
func (s *Service) Validate(p directmessage.DirectChatSeenAckPayload) error {
	var errs []error
	if p.ChatID == "" {
		errs = append(errs, errors.New("chatId: required"))
	}
	if p.SenderID == "" {
		errs = append(errs, errors.New("senderId: required"))
	}
	switch {
	case len(p.MessageIDs) == 0:
		errs = append(errs, errors.New("messageIds: required (non-empty)"))
	case len(p.MessageIDs) > MaxBatchSize:
		errs = append(errs, fmt.Errorf("messageIds: too many (%d > %d)", len(p.MessageIDs), MaxBatchSize))
	default:
		for i, id := range p.MessageIDs {
			if id == "" {
				errs = append(errs, fmt.Errorf("messageIds[%d]: empty", i))
			}
		}
	}
	return errors.Join(errs...)
}

// Compile-time assertion: Service satisfies the domain interface.
var _ directmessage.DirectMessageSeenAckValidator = (*Service)(nil)
