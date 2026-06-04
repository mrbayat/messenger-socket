// Package callcreatewebrtcvalidator is the application-layer
// structural validator for the inbound CALL_CREATE_WEBRTC payload.
// Pure function wrapped in a struct so DI can register it; no business
// services, no I/O, no infrastructure imports.
//
// Wire contract: the handler translates a non-nil returned error into
// a categorical BAD_REQUEST socket event. The error's text is for
// server-side observability only and is NEVER placed on the wire.
package callcreatewebrtcvalidator

import (
	"errors"

	"socket-gateway-service/internal/domain/call"
)

// Service is the canonical call.CreateWebRtcValidator implementation.
// Stateless; safe for concurrent use.
type Service struct{}

// NewService constructs the validator.
func NewService() *Service { return &Service{} }

// Validate checks the required fields + direction enum of a
// CALL_CREATE_WEBRTC payload.
func (*Service) Validate(p call.CreateWebRtcPayload) error {
	var errs []error
	if p.CallRoomID == "" {
		errs = append(errs, errors.New("callRoomId: required"))
	}
	if p.Direction == "" {
		errs = append(errs, errors.New("direction: required"))
	} else if !p.Direction.IsValid() {
		errs = append(errs, errors.New("direction: invalid-enum"))
	}
	return errors.Join(errs...)
}

// Compile-time assertion that Service satisfies the domain interface.
var _ call.CreateWebRtcValidator = (*Service)(nil)
