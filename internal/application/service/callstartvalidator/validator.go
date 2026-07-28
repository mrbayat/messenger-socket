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
	"encoding/base64"
	"errors"
	"fmt"

	"socket-gateway-service/internal/domain/call"
)

// Service is the canonical call.StartCallValidator implementation.
// Stateless; safe for concurrent use.
type Service struct{}

// NewService constructs the validator.
func NewService() *Service { return &Service{} }

// Validate checks the required fields and enum membership of a
// CALL_START payload. All violations are composed via errors.Join so
// server-side diagnostics see every field error at once.
//
// Self-call (calleeId == callerUserId) is NOT checked here — the
// validator is pure and has no knowledge of the authenticated caller.
// The handler performs that check after resolving the session.
func (*Service) Validate(p call.StartCallPayload) error {
	var errs []error

	if p.CalleeID == "" {
		errs = append(errs, errors.New("calleeId: required"))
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
		if e.ReceiverDeviceID == "" {
			errs = append(errs, fmt.Errorf("envelopes[%d].receiverDeviceID: required", i))
		} else if len(e.ReceiverDeviceID) > call.MaxCallStartReceiverDeviceIDLen {
			errs = append(errs, fmt.Errorf("envelopes[%d].receiverDeviceID: exceeds maximum length of %d", i, call.MaxCallStartReceiverDeviceIDLen))
		}
		if e.Ciphertext == "" {
			errs = append(errs, fmt.Errorf("envelopes[%d].ciphertext: required", i))
		} else {
			if len(e.Ciphertext) > call.MaxCallStartCiphertextLen {
				errs = append(errs, fmt.Errorf("envelopes[%d].ciphertext: exceeds maximum length of %d", i, call.MaxCallStartCiphertextLen))
			}
			if _, err := base64.StdEncoding.DecodeString(e.Ciphertext); err != nil {
				errs = append(errs, fmt.Errorf("envelopes[%d].ciphertext: invalid-base64", i))
			}
		}
	}

	return errors.Join(errs...)
}

// Compile-time assertion that Service satisfies the domain interface.
var _ call.StartCallValidator = (*Service)(nil)
