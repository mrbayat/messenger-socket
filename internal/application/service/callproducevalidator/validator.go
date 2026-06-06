// Package callproducevalidator is the application-layer structural
// validator for the inbound CALL_PRODUCE payload. Pure function
// wrapped in a struct so DI can register it; no business services, no
// I/O, no infrastructure imports.
//
// Wire contract: the handler translates a non-nil returned error into
// a categorical BAD_REQUEST socket event. The error's text is for
// server-side observability only and is NEVER placed on the wire.
//
// rtpParameters is validated only as a non-empty string — the gateway
// is a forwarder; the RTP structure is the media service's concern.
package callproducevalidator

import (
	"errors"

	"socket-gateway-service/internal/domain/call"
)

// Service is the canonical call.ProduceValidator implementation.
// Stateless; safe for concurrent use.
type Service struct{}

// NewService constructs the validator.
func NewService() *Service { return &Service{} }

// Validate checks the required fields + kind enum of a CALL_PRODUCE
// payload.
func (*Service) Validate(p call.ProducePayload) error {
	var errs []error
	if p.TransportID == "" {
		errs = append(errs, errors.New("transportId: required"))
	}
	if p.CallRoomID == "" {
		errs = append(errs, errors.New("callRoomId: required"))
	}
	if p.Kind == "" {
		errs = append(errs, errors.New("kind: required"))
	} else if !p.Kind.IsValid() {
		errs = append(errs, errors.New("kind: invalid-enum"))
	}
	if p.RtpParameters == "" {
		errs = append(errs, errors.New("rtpParameters: required"))
	}
	return errors.Join(errs...)
}

// Compile-time assertion that Service satisfies the domain interface.
var _ call.ProduceValidator = (*Service)(nil)
