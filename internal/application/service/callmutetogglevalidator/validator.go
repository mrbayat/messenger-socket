// Package callmutetogglevalidator is the application-layer structural
// validator for the inbound CALL_MUTE_TOGGLE payload. Pure function
// wrapped in a struct so DI can register it; no business services, no
// I/O, no infrastructure imports.
//
// Wire contract: the handler translates a non-nil returned error into
// a categorical BAD_REQUEST socket event. The error's text is for
// server-side observability only and is NEVER placed on the wire.
package callmutetogglevalidator

import (
	"errors"

	"socket-gateway-service/internal/domain/call"
)

// Service is the canonical call.MuteToggleValidator implementation.
// Stateless; safe for concurrent use.
type Service struct{}

// NewService constructs the validator.
func NewService() *Service { return &Service{} }

// Validate checks the required fields of a CALL_MUTE_TOGGLE payload.
// Muted must be present (pointer non-nil); both true and false are valid.
func (*Service) Validate(p call.MuteTogglePayload) error {
	var errs []error
	if p.ProducerID == "" {
		errs = append(errs, errors.New("producerId: required"))
	}
	if p.CallRoomID == "" {
		errs = append(errs, errors.New("callRoomId: required"))
	}
	if p.Muted == nil {
		errs = append(errs, errors.New("muted: required"))
	}
	return errors.Join(errs...)
}

var _ call.MuteToggleValidator = (*Service)(nil)
