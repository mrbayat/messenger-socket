// Package directmessagevalidator is the application-layer validator
// for DIRECT_MESSAGE_SEND. Three layers (common → devices → type-
// specific strategy) gated by fail-fast-per-layer semantics:
//
//   - Within one layer: collect every violation so the client sees
//     all of its field errors in one round-trip.
//   - Between layers: stop on the first non-empty layer so expensive
//     checks (any future async work) don't run on payloads that
//     already failed cheap ones.
//
// Strategy hooks per MessageType exist as no-op stubs in this phase
// — they are the extension point future phases use to add type-
// specific rules (e.g., "image messages must carry a caption").
// All eight stubs return nil; the registry is populated at construction
// so adding real bodies is a one-line edit per strategy.
//
// Onion: depends only on the domain validation package and the
// MessageType enum. No business services, no I/O, no infrastructure
// imports. The validator is a pure function wrapped in a struct so
// DI can register it.
package directmessagevalidator

import (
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

// Validate runs the three-layer pipeline. Empty (or nil) return
// means the payload is structurally valid.
//
// Fail-fast interpretation: gate by layer, collect within layer.
// Layer 1 (common fields) and Layer 2 (devices structure) each run
// to completion and return ALL their violations on failure. Layer
// 3 (type-specific strategy) runs only after the first two layers
// pass — at this phase that's a no-op call but it's where future
// type-specific rules will live, including any potentially
// expensive checks.
func (s *Service) Validate(p directmessage.DirectChatMessagePayload) []directmessage.ValidationError {
	if errs := validateCommon(p); len(errs) > 0 {
		return errs
	}
	if errs := validateDevices(p.Devices); len(errs) > 0 {
		return errs
	}

	strategy, ok := s.strategies[p.MessageType]
	if !ok {
		// Defensive: Layer 1's enum check should have already
		// rejected unknown MessageTypes. If we somehow reach this
		// branch the registry is out of sync with the enum — surface
		// it as INVALID_ENUM rather than panicking.
		return []directmessage.ValidationError{{
			Field:   "messageType",
			Code:    directmessage.ErrCodeInvalidEnum,
			Message: "no validator registered for messageType",
		}}
	}
	return strategy.Validate(p)
}

// validateCommon is Layer 1: required fields + enum membership.
// Allocates only on the failure path — the happy path returns a nil
// slice with zero heap pressure.
func validateCommon(p directmessage.DirectChatMessagePayload) []directmessage.ValidationError {
	var errs []directmessage.ValidationError

	if p.MessageID == "" {
		errs = append(errs, directmessage.ValidationError{
			Field: "messageId", Code: directmessage.ErrCodeRequired, Message: "messageId is required",
		})
	}
	if p.MessageType == "" {
		errs = append(errs, directmessage.ValidationError{
			Field: "messageType", Code: directmessage.ErrCodeRequired, Message: "messageType is required",
		})
	} else if !p.MessageType.IsValid() {
		errs = append(errs, directmessage.ValidationError{
			Field: "messageType", Code: directmessage.ErrCodeInvalidEnum, Message: "messageType is not a recognized value",
		})
	}
	if p.ChatID == "" {
		errs = append(errs, directmessage.ValidationError{
			Field: "chatId", Code: directmessage.ErrCodeRequired, Message: "chatId is required",
		})
	}
	// Zero is treated as "missing" — the alternative is *int64 with
	// pointer-nil semantics, but a 1970-epoch timestamp from a
	// messenger client is effectively "not present" and adding
	// nullable indirection costs more than it earns at this scale.
	if p.Timestamp == 0 {
		errs = append(errs, directmessage.ValidationError{
			Field: "timestamp", Code: directmessage.ErrCodeRequired, Message: "timestamp is required",
		})
	}
	if p.ReceiverUserID == "" {
		errs = append(errs, directmessage.ValidationError{
			Field: "receiverUserId", Code: directmessage.ErrCodeRequired, Message: "receiverUserId is required",
		})
	}

	return errs
}

// validateDevices is Layer 2: presence, count cap, per-device
// structure. Indexed field paths (`devices[N].field`) so the
// client can map errors back to specific entries in its form.
//
// Notable: when the count exceeds MaxDevicesPerMessage we record
// the TOO_MANY error but DO NOT early-return — we also iterate
// the slice and surface any per-device structural issues so the
// client fixes count AND structure in one round-trip.
func validateDevices(devices []directmessage.DeviceCiphertext) []directmessage.ValidationError {
	var errs []directmessage.ValidationError

	if len(devices) == 0 {
		// Empty slice has nothing to iterate, so cheap early return.
		return []directmessage.ValidationError{{
			Field: "devices", Code: directmessage.ErrCodeRequired, Message: "devices is required and must be non-empty",
		}}
	}
	if len(devices) > directmessage.MaxDevicesPerMessage {
		errs = append(errs, directmessage.ValidationError{
			Field:   "devices",
			Code:    directmessage.ErrCodeTooMany,
			Message: fmt.Sprintf("devices count exceeds maximum of %d", directmessage.MaxDevicesPerMessage),
		})
	}

	for i, d := range devices {
		if d.ReceiverDeviceID == "" {
			errs = append(errs, directmessage.ValidationError{
				Field:   fmt.Sprintf("devices[%d].receiverDeviceId", i),
				Code:    directmessage.ErrCodeRequired,
				Message: "device receiverDeviceId is required",
			})
		}
		if d.Ciphertext == "" {
			errs = append(errs, directmessage.ValidationError{
				Field:   fmt.Sprintf("devices[%d].ciphertext", i),
				Code:    directmessage.ErrCodeRequired,
				Message: "device ciphertext is required",
			})
		}
	}

	return errs
}

// ─── Per-MessageType strategy stubs ───────────────────────────────
//
// All eight return nil today. Each stub is the future home of one
// MessageType's specific rules. Filling in (say) imageStrategy
// later is a one-file change — the validator, the registry, and
// the other seven stubs stay untouched.

type textStrategy struct{}

func (textStrategy) MessageType() chat.MessageType { return chat.MessageTypeText }
func (textStrategy) Validate(directmessage.DirectChatMessagePayload) []directmessage.ValidationError {
	return nil
}

type imageStrategy struct{}

func (imageStrategy) MessageType() chat.MessageType { return chat.MessageTypeImage }
func (imageStrategy) Validate(directmessage.DirectChatMessagePayload) []directmessage.ValidationError {
	return nil
}

type videoStrategy struct{}

func (videoStrategy) MessageType() chat.MessageType { return chat.MessageTypeVideo }
func (videoStrategy) Validate(directmessage.DirectChatMessagePayload) []directmessage.ValidationError {
	return nil
}

type audioStrategy struct{}

func (audioStrategy) MessageType() chat.MessageType { return chat.MessageTypeAudio }
func (audioStrategy) Validate(directmessage.DirectChatMessagePayload) []directmessage.ValidationError {
	return nil
}

type documentStrategy struct{}

func (documentStrategy) MessageType() chat.MessageType { return chat.MessageTypeDocument }
func (documentStrategy) Validate(directmessage.DirectChatMessagePayload) []directmessage.ValidationError {
	return nil
}

type voiceStrategy struct{}

func (voiceStrategy) MessageType() chat.MessageType { return chat.MessageTypeVoice }
func (voiceStrategy) Validate(directmessage.DirectChatMessagePayload) []directmessage.ValidationError {
	return nil
}

type locationStrategy struct{}

func (locationStrategy) MessageType() chat.MessageType { return chat.MessageTypeLocation }
func (locationStrategy) Validate(directmessage.DirectChatMessagePayload) []directmessage.ValidationError {
	return nil
}

type cameraVideoStrategy struct{}

func (cameraVideoStrategy) MessageType() chat.MessageType { return chat.MessageTypeCameraVideo }
func (cameraVideoStrategy) Validate(directmessage.DirectChatMessagePayload) []directmessage.ValidationError {
	return nil
}
