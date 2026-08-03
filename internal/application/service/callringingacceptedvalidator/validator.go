// Package callringingacceptedvalidator is the application-layer
// structural validator for the inbound CALL_RINGING_ACCEPTED payload.
// Pure function wrapped in a struct so DI can register it; no business
// services, no I/O, no infrastructure imports.
//
// Wire contract: the handler translates a non-nil returned error into
// a categorical BAD_REQUEST socket event. The error's text is for
// server-side observability only and is NEVER placed on the wire.
package callringingacceptedvalidator

import (
	"errors"

	"socket-gateway-service/internal/domain/call"
)

// Service is the canonical call.RingingAcceptedCallValidator
// implementation. Stateless; safe for concurrent use.
type Service struct{}

// NewService constructs the validator.
func NewService() *Service { return &Service{} }

// Validate checks the required fields of a CALL_RINGING_ACCEPTED
// payload.
func (*Service) Validate(p call.RingingAcceptedCallPayload) error {
	if p.CallRoomID == "" {
		return errors.New("callRoomId: required")
	}
	return nil
}

// Compile-time assertion that Service satisfies the domain interface.
var _ call.RingingAcceptedCallValidator = (*Service)(nil)
