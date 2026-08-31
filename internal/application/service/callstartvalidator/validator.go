// Package callstartvalidator is the application-layer structural
// validator for CALL_START. Pure function wrapped in a struct so DI
// can register it; no business services, no I/O, no infrastructure
// imports.
//
// Wire contract: the handler translates a non-nil returned error into
// a categorical BAD_REQUEST socket event. The error's text is for
// server-side observability only and is NEVER placed on the wire —
// same security boundary as the directmessagevalidator.
package callstartvalidator

import (
	"errors"
	"fmt"
	"strings"

	"socket-gateway-service/internal/domain/call"
	domainciphertext "socket-gateway-service/internal/domain/ciphertext"
	domainuuid "socket-gateway-service/internal/domain/uuid"
)

// Service is the canonical call.StartCallValidator implementation.
// Stateless; safe for concurrent use.
type Service struct{}

// NewService constructs the validator.
func NewService() *Service { return &Service{} }

// Validate checks the required fields and enum membership of a
// CALL_START payload. calleeId is a user id (UUIDv7). Envelopes are
// capped at MaxEnvelopesPerCallStart (3). All violations are composed
// via errors.Join so server-side diagnostics see every field error at
// once.
//
// Self-call (calleeId == callerUserId) is NOT checked here — the
// validator is pure and has no knowledge of the authenticated caller.
// The handler performs that check after resolving the session.
func (*Service) Validate(p call.StartCallPayload) error {
	var errs []error

	calleeID := strings.TrimSpace(p.CalleeID)
	if calleeID == "" {
		errs = append(errs, errors.New("calleeId: required"))
	} else if !domainuuid.IsValidV7(calleeID) {
		errs = append(errs, fmt.Errorf("calleeId: must be a valid uuidv7 (got %q)", p.CalleeID))
	}

	if p.CallType == "" {
		errs = append(errs, errors.New("callType: required"))
	} else if !p.CallType.IsValid() {
		errs = append(errs, errors.New("callType: invalid-enum"))
	}
	if p.ChatType == "" {
		errs = append(errs, errors.New("chatType: required"))
	} else if !p.ChatType.IsValid() {
		errs = append(errs, errors.New("chatType: invalid-enum"))
	}
	if err := validateEnvelopes(p.Envelopes); err != nil {
		errs = append(errs, err)
	}

	return errors.Join(errs...)
}

func validateEnvelopes(envelopes []call.CallStartEnvelope) error {
	if len(envelopes) < call.MinEnvelopesPerCallStart {
		return errors.New("envelopes: required and must be non-empty")
	}

	var errs []error
	if len(envelopes) > call.MaxEnvelopesPerCallStart {
		errs = append(errs, fmt.Errorf("envelopes: count exceeds maximum of %d", call.MaxEnvelopesPerCallStart))
	}

	for i, e := range envelopes {
		deviceID := strings.TrimSpace(e.ReceiverDeviceID)
		if deviceID == "" {
			errs = append(errs, fmt.Errorf("envelopes[%d].receiverDeviceID: required", i))
		} else if !domainuuid.IsValidV7(deviceID) {
			errs = append(errs, fmt.Errorf("envelopes[%d].receiverDeviceID: must be a valid uuidv7 (got %q)", i, e.ReceiverDeviceID))
		} else if len(deviceID) > call.MaxCallStartReceiverDeviceIDLen {
			errs = append(errs, fmt.Errorf("envelopes[%d].receiverDeviceID: exceeds maximum length of %d", i, call.MaxCallStartReceiverDeviceIDLen))
		}

		if err := domainciphertext.Validate(e.Ciphertext); err != nil {
			errs = append(errs, fmt.Errorf("envelopes[%d].ciphertext: %s", i, err.Error()))
		}
	}

	return errors.Join(errs...)
}

// Compile-time assertion that Service satisfies the domain interface.
var _ call.StartCallValidator = (*Service)(nil)
