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
	"fmt"
	"strings"

	"socket-gateway-service/internal/domain/call"
	domainuuid "socket-gateway-service/internal/domain/uuid"
)

// Service is the canonical call.MuteToggleValidator implementation.
// Stateless; safe for concurrent use.
type Service struct{}

// NewService constructs the validator.
func NewService() *Service { return &Service{} }

// Validate checks the required fields of a CALL_MUTE_TOGGLE payload.
// callRoomId is generated server-side as UUIDv7 (RFC 9562); anything
// else is a structural reject. Muted must be present (pointer
// non-nil); both true and false are valid. Kind is optional: empty
// or omitted is allowed (handler defaults to audio); any other
// value besides audio/video is a structural reject. All violations
// are composed via errors.Join so server-side diagnostics see every
// field error at once.
func (*Service) Validate(p call.MuteTogglePayload) error {
	var errs []error

	if strings.TrimSpace(p.ProducerID) == "" {
		errs = append(errs, errors.New("producerId: required"))
	}

	callRoomID := strings.TrimSpace(p.CallRoomID)
	if callRoomID == "" {
		errs = append(errs, errors.New("callRoomId: required"))
	} else if !domainuuid.IsValidV7(callRoomID) {
		errs = append(errs, fmt.Errorf("callRoomId: must be a valid uuidv7 (got %q)", p.CallRoomID))
	}

	if p.Muted == nil {
		errs = append(errs, errors.New("muted: required"))
	}

	kind := call.MediaKind(strings.TrimSpace(string(p.Kind)))
	if kind != "" && !kind.IsValid() {
		errs = append(errs, errors.New("kind: invalid-enum"))
	}

	return errors.Join(errs...)
}

var _ call.MuteToggleValidator = (*Service)(nil)
