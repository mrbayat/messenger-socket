// Package callconsumevalidator is the application-layer structural
// validator for the inbound CALL_CONSUME payload. Pure function
// wrapped in a struct so DI can register it; no business services, no
// I/O, no infrastructure imports.
//
// Wire contract: the handler translates a non-nil returned error into
// a categorical BAD_REQUEST socket event. The error's text is for
// server-side observability only and is NEVER placed on the wire.
//
// rtpCapabilities is validated only as a non-empty string — the gateway
// is a forwarder; capability structure is the media service's concern.
// There is intentionally NO kind field: the producer's kind determines
// the consumer's kind.
package callconsumevalidator

import (
	"errors"

	"socket-gateway-service/internal/domain/call"
)

// Service is the canonical call.ConsumeValidator implementation.
// Stateless; safe for concurrent use.
type Service struct{}

// NewService constructs the validator.
func NewService() *Service { return &Service{} }

// Validate checks the required fields of a CALL_CONSUME payload.
func (*Service) Validate(p call.ConsumePayload) error {
	var errs []error
	if p.ProducerID == "" {
		errs = append(errs, errors.New("producerId: required"))
	}
	if p.CallRoomID == "" {
		errs = append(errs, errors.New("callRoomId: required"))
	}
	if p.RtpCapabilities == "" {
		errs = append(errs, errors.New("rtpCapabilities: required"))
	}
	return errors.Join(errs...)
}

// Compile-time assertion that Service satisfies the domain interface.
var _ call.ConsumeValidator = (*Service)(nil)
