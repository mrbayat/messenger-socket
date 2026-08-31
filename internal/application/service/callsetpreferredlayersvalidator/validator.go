// Package callsetpreferredlayersvalidator is the application-layer
// structural validator for the inbound CALL_SET_PREFERRED_LAYERS
// payload. Pure function wrapped in a struct so DI can register it;
// no business services, no I/O, no infrastructure imports.
//
// Wire contract: the handler translates a non-nil returned error into
// a categorical BAD_REQUEST socket event. The error's text is for
// server-side observability only and is NEVER placed on the wire.
//
// Layer bounds are NOT enforced here — media-service clamps / rejects
// out-of-range values. spatialLayer: 0 is valid (low RID).
package callsetpreferredlayersvalidator

import (
	"errors"

	"socket-gateway-service/internal/domain/call"
)

// Service is the canonical call.SetPreferredLayersValidator
// implementation. Stateless; safe for concurrent use.
type Service struct{}

// NewService constructs the validator.
func NewService() *Service { return &Service{} }

// Validate checks the required fields of a CALL_SET_PREFERRED_LAYERS
// payload. temporalLayer is optional when nil; when present any int32
// (including 0) is accepted.
func (*Service) Validate(p call.SetPreferredLayersPayload) error {
	var errs []error
	if p.CallRoomID == "" {
		errs = append(errs, errors.New("callRoomId: required"))
	}
	if p.ConsumerID == "" {
		errs = append(errs, errors.New("consumerId: required"))
	}
	if p.SpatialLayer == nil {
		errs = append(errs, errors.New("spatialLayer: required"))
	}
	return errors.Join(errs...)
}

// Compile-time assertion that Service satisfies the domain interface.
var _ call.SetPreferredLayersValidator = (*Service)(nil)
