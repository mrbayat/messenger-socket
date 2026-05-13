// Package directmessagevalidator is the application-layer validator
// for DIRECT_MESSAGE_SEND. Three layers (common → devices → type-
// specific strategy) gated by fail-fast-per-layer semantics:
//
//   - Within one layer: collect every violation so server-side
//     diagnostics see all of a payload's field errors at once.
//   - Between layers: stop on the first non-empty layer so expensive
//     checks (any future async work) don't run on payloads that
//     already failed cheap ones.
//
// Wire contract: the caller (handler / use case) translates a non-nil
// returned error into a BAD_REQUEST socket event via
// SocketErrorResponder. The error's text is NOT placed on the wire;
// it exists only for server-side observability. See
// internal/domain/socketio/error_envelope.go for the security
// rationale.
//
// Strategy hooks per MessageType exist as no-op stubs in this phase
// — they are the extension point future phases use to add type-
// specific rules (e.g., "image messages must carry a caption").
// All eight stubs return nil; the registry is populated at
// construction so adding real bodies is a one-line edit per
// strategy.
//
// Onion: depends only on the domain validation package and the
// MessageType enum. No business services, no I/O, no infrastructure
// imports. The validator is a pure function wrapped in a struct so
// DI can register it.
package directmessagevalidator

import (
	"errors"
	"fmt"

	"github.com/matfa/api-gateway-websocket/internal/domain/chat"
	"github.com/matfa/api-gateway-websocket/internal/domain/chat/directmessage"
)

// Service is the canonical DirectMessageSendValidator
// implementation. Stateless once constructed; safe for concurrent
// use across goroutines.
type Service struct {
	strategies map[chat.MessageType]directmessage.MessageTypeStrategy
}

// NewService wires the validator with the eight per-MessageType
// strategy stubs registered for O(1) lookup. The stubs are
// internal to this package — future per-type validation work
// changes one stub's Validate body and nothing else.
func NewService() *Service {
	stubs := []directmessage.MessageTypeStrategy{
		textStrategy{},
		imageStrategy{},
		videoStrategy{},
		audioStrategy{},
		documentStrategy{},
		voiceStrategy{},
		locationStrategy{},
		cameraVideoStrategy{},
	}
	m := make(map[chat.MessageType]directmessage.MessageTypeStrategy, len(stubs))
	for _, s := range stubs {
		m[s.MessageType()] = s
	}
	return &Service{strategies: m}
}

// Validate runs the three-layer pipeline. Returns nil if the payload
// is structurally valid; a non-nil joined error (errors.Join of each
// per-field violation) otherwise.
//
// Fail-fast interpretation: gate by layer, collect within layer.
// Layer 1 (common fields) and Layer 2 (devices structure) each run
// to completion and surface ALL their violations on failure. Layer
// 3 (type-specific strategy) runs only after the first two layers
// pass — at this phase that's a no-op call but it's where future
// type-specific rules will live.
func (s *Service) Validate(p directmessage.DirectChatMessagePayload) error {
	if err := validateCommon(p); err != nil {
		return err
	}
	if err := validateDevices(p.Devices); err != nil {
		return err
	}

	strategy, ok := s.strategies[p.MessageType]
	if !ok {
		// Defensive: Layer 1's enum check should have already
		// rejected unknown MessageTypes. If we reach here the
		// registry is out of sync with the enum — surface it as an
		// internal-diagnostic error so observability picks it up;
		// the client still sees a generic BAD_REQUEST upstream.
		return errors.New("messageType: no validator registered")
	}
	return strategy.Validate(p)
}

// validateCommon is Layer 1: required fields + enum membership.
// Composes per-field violations via errors.Join. Returns nil on the
// happy path with no allocations beyond the call.
func validateCommon(p directmessage.DirectChatMessagePayload) error {
	var errs []error

	if p.MessageID == "" {
		errs = append(errs, errors.New("messageId: required"))
	}
	if p.MessageType == "" {
		errs = append(errs, errors.New("messageType: required"))
	} else if !p.MessageType.IsValid() {
		errs = append(errs, errors.New("messageType: invalid-enum"))
	}
	if p.ChatID == "" {
		errs = append(errs, errors.New("chatId: required"))
	}
	// Zero is treated as "missing" — the alternative is *int64 with
	// pointer-nil semantics, but a 1970-epoch timestamp from a
	// messenger client is effectively "not present" and adding
	// nullable indirection costs more than it earns at this scale.
	if p.Timestamp == 0 {
		errs = append(errs, errors.New("timestamp: required"))
	}
	if p.ReceiverUserID == "" {
		errs = append(errs, errors.New("receiverUserId: required"))
	}

	return errors.Join(errs...)
}

// validateDevices is Layer 2: presence, count cap, per-device
// structure. Indexed field paths (`devices[N].field`) so server-side
// diagnostics can locate the offending entry.
//
// Notable: when the count exceeds MaxDevicesPerMessage we record the
// over-cap violation AND still iterate the slice — diagnostics
// surface count AND structure issues at once rather than peeling
// them off across retries.
func validateDevices(devices []directmessage.DeviceCiphertext) error {
	if len(devices) == 0 {
		return errors.New("devices: required and must be non-empty")
	}

	var errs []error
	if len(devices) > directmessage.MaxDevicesPerMessage {
		errs = append(errs, fmt.Errorf("devices: count exceeds maximum of %d", directmessage.MaxDevicesPerMessage))
	}

	for i, d := range devices {
		if d.ReceiverDeviceID == "" {
			errs = append(errs, fmt.Errorf("devices[%d].receiverDeviceId: required", i))
		}
		if d.Ciphertext == "" {
			errs = append(errs, fmt.Errorf("devices[%d].ciphertext: required", i))
		}
	}

	return errors.Join(errs...)
}

// ─── Per-MessageType strategy stubs ───────────────────────────────
//
// All eight return nil today. Each stub is the future home of one
// MessageType's specific rules. Filling in (say) imageStrategy
// later is a one-file change — the validator, the registry, and
// the other seven stubs stay untouched.

type textStrategy struct{}

func (textStrategy) MessageType() chat.MessageType                  { return chat.MessageTypeText }
func (textStrategy) Validate(directmessage.DirectChatMessagePayload) error { return nil }

type imageStrategy struct{}

func (imageStrategy) MessageType() chat.MessageType                  { return chat.MessageTypeImage }
func (imageStrategy) Validate(directmessage.DirectChatMessagePayload) error { return nil }

type videoStrategy struct{}

func (videoStrategy) MessageType() chat.MessageType                  { return chat.MessageTypeVideo }
func (videoStrategy) Validate(directmessage.DirectChatMessagePayload) error { return nil }

type audioStrategy struct{}

func (audioStrategy) MessageType() chat.MessageType                  { return chat.MessageTypeAudio }
func (audioStrategy) Validate(directmessage.DirectChatMessagePayload) error { return nil }

type documentStrategy struct{}

func (documentStrategy) MessageType() chat.MessageType                  { return chat.MessageTypeDocument }
func (documentStrategy) Validate(directmessage.DirectChatMessagePayload) error { return nil }

type voiceStrategy struct{}

func (voiceStrategy) MessageType() chat.MessageType                  { return chat.MessageTypeVoice }
func (voiceStrategy) Validate(directmessage.DirectChatMessagePayload) error { return nil }

type locationStrategy struct{}

func (locationStrategy) MessageType() chat.MessageType                  { return chat.MessageTypeLocation }
func (locationStrategy) Validate(directmessage.DirectChatMessagePayload) error { return nil }

type cameraVideoStrategy struct{}

func (cameraVideoStrategy) MessageType() chat.MessageType                  { return chat.MessageTypeCameraVideo }
func (cameraVideoStrategy) Validate(directmessage.DirectChatMessagePayload) error { return nil }
