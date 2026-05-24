// Package editdirectmessagevalidator is the application-layer
// validator for EDIT_DIRECT_MESSAGE. Two layers (common fields →
// envelopes structure) gated by fail-fast-per-layer semantics —
// same shape as DIRECT_MESSAGE_SEND's validator, minus the
// per-MessageType strategy layer (edit doesn't carry messageType
// on the wire).
//
// Within one layer: collect every violation so server-side
// diagnostics see all of a payload's field errors at once.
// Between layers: stop on the first non-empty layer.
//
// Wire contract: the caller (handler) translates a non-nil returned
// error into a BAD_REQUEST socket event via SocketErrorResponder.
// The error's text is NOT placed on the wire; it exists only for
// server-side observability. See
// internal/domain/socketio/error_envelope.go for the security
// rationale.
//
// Onion: depends only on the domain validation package. No business
// services, no I/O, no infrastructure imports. The validator is a
// pure function wrapped in a struct so DI can register it.
package editdirectmessagevalidator

import (
	"errors"
	"fmt"

	"socket-gateway-service/internal/domain/chat/directmessage"
)

// Service is the canonical EditDirectMessageValidator implementation.
// Stateless once constructed; safe for concurrent use across
// goroutines.
type Service struct{}

// NewService wires the validator. No dependencies — edit validation
// has no per-MessageType strategies (the messageType isn't carried
// on the edit wire; the original message's type is immutable across
// edits).
func NewService() *Service {
	return &Service{}
}

// Validate runs the two-layer pipeline. Returns nil if the payload
// is structurally valid; a non-nil joined error (errors.Join of
// each per-field violation) otherwise.
//
// Fail-fast interpretation: gate by layer, collect within layer.
// Layer 1 (common fields) and Layer 2 (envelopes structure) each
// run to completion and surface ALL their violations on failure.
func (s *Service) Validate(p directmessage.EditDirectChatMessagePayload) error {
	if err := validateCommon(p); err != nil {
		return err
	}
	if err := validateEnvelopes(p.Envelopes); err != nil {
		return err
	}
	return nil
}

// validateCommon is Layer 1: required fields. Composes per-field
// violations via errors.Join. Returns nil on the happy path with
// no allocations beyond the call.
//
// Notably absent vs DIRECT_MESSAGE_SEND's common validator:
// no messageType (edit doesn't carry one), no timestamp (the
// gateway never reads inbound edit timestamps — clients embed any
// edit-time inside the ciphertext if they want one).
func validateCommon(p directmessage.EditDirectChatMessagePayload) error {
	var errs []error

	if p.MessageID == "" {
		errs = append(errs, errors.New("messageId: required"))
	}
	if p.ChatID == "" {
		errs = append(errs, errors.New("chatId: required"))
	}
	if p.ReceiverUserID == "" {
		errs = append(errs, errors.New("receiverUserId: required"))
	}

	return errors.Join(errs...)
}

// validateEnvelopes is Layer 2: presence, count cap, per-envelope
// structure. Identical rules to DIRECT_MESSAGE_SEND's envelope
// validator — same MessageEnvelope type, same Min/Max bounds, same
// per-envelope shape (DeviceID + Ciphertext both required; the
// IsSenderCompanion bool is intrinsically valid regardless of
// value).
//
// Validation does NOT enforce the companion/receiver distribution
// — zero companion envelopes (sender has only one device) or zero
// receiver envelopes are structurally valid; the dispatchers
// handle empty subsets gracefully.
func validateEnvelopes(envelopes []directmessage.MessageEnvelope) error {
	if len(envelopes) < directmessage.MinEnvelopesPerMessage {
		return errors.New("envelopes: required and must be non-empty")
	}

	var errs []error
	if len(envelopes) > directmessage.MaxEnvelopesPerMessage {
		errs = append(errs, fmt.Errorf("envelopes: count exceeds maximum of %d", directmessage.MaxEnvelopesPerMessage))
	}

	for i, e := range envelopes {
		if e.DeviceID == "" {
			errs = append(errs, fmt.Errorf("envelopes[%d].deviceId: required", i))
		}
		if e.Ciphertext == "" {
			errs = append(errs, fmt.Errorf("envelopes[%d].ciphertext: required", i))
		}
	}

	return errors.Join(errs...)
}

// Compile-time assertion: Service satisfies the domain interface.
var _ directmessage.EditDirectMessageValidator = (*Service)(nil)
