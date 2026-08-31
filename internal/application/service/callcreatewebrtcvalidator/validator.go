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
	"fmt"
	"strings"

	"socket-gateway-service/internal/domain/call"
	domainuuid "socket-gateway-service/internal/domain/uuid"
)

// Service is the canonical call.CreateWebRtcValidator implementation.
// Stateless; safe for concurrent use.
type Service struct{}

// NewService constructs the validator.
func NewService() *Service { return &Service{} }

// Validate checks the required fields + direction enum of a
// CALL_CREATE_WEBRTC payload. callRoomId is generated server-side as
// UUIDv7 (RFC 9562); anything else is a structural reject. All
// violations are composed via errors.Join so server-side diagnostics
// see every field error at once.
func (*Service) Validate(p call.CreateWebRtcPayload) error {
	var errs []error

	callRoomID := strings.TrimSpace(p.CallRoomID)
	if callRoomID == "" {
		errs = append(errs, errors.New("callRoomId: required"))
	} else if !domainuuid.IsValidV7(callRoomID) {
		errs = append(errs, fmt.Errorf("callRoomId: must be a valid uuidv7 (got %q)", p.CallRoomID))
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
