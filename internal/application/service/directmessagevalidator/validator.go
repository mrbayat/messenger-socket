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
// All nine stubs return nil; the registry is populated at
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

	"socket-gateway-service/internal/domain/chat"
	"socket-gateway-service/internal/domain/chat/chatid"
	"socket-gateway-service/internal/domain/chat/directmessage"
	domainciphertext "socket-gateway-service/internal/domain/ciphertext"
	domainuuid "socket-gateway-service/internal/domain/uuid"
)

// Service is the canonical DirectMessageSendValidator
// implementation. Stateless once constructed; safe for concurrent
// use across goroutines.
type Service struct {
	strategies map[chat.MessageType]directmessage.MessageTypeStrategy
}

// NewService wires the validator with the nine per-MessageType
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
		callStrategy{},
	}
	m := make(map[chat.MessageType]directmessage.MessageTypeStrategy, len(stubs))
	for _, s := range stubs {
		m[s.MessageType()] = s
	}
	return &Service{strategies: m}
}

// Validate runs the three-layer pipeline. Returns nil if the payload
// is structurally valid; a non-nil joined error (errors.Join of each
// per-field violation) otherwise. senderUserID is the authenticated
// session user — compared to ReceiverUserID for the self-chat rule.
//
// Fail-fast interpretation: gate by layer, collect within layer.
// Layer 1 (common fields) and Layer 2 (devices structure) each run
// to completion and surface ALL their violations on failure. The
// self-chat companion-only check runs after Layer 2. Layer 3
// (type-specific strategy) runs only after those pass — at this
// phase that's a no-op call but it's where future type-specific
// rules will live.
func (s *Service) Validate(p directmessage.DirectChatMessagePayload, senderUserID string) error {
	if err := validateCommon(p); err != nil {
		return err
	}
	if err := validateEnvelopes(p.Envelopes); err != nil {
		return err
	}
	if err := validateSelfChatEnvelopes(p, senderUserID); err != nil {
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
	} else if !domainuuid.IsValidV7(p.MessageID) {
		errs = append(errs, fmt.Errorf("messageId: must be a valid uuidv7 (got %q)", p.MessageID))
	}
	if p.MessageType == "" {
		errs = append(errs, errors.New("messageType: required"))
	} else if !p.MessageType.IsValid() {
		errs = append(errs, errors.New("messageType: invalid-enum"))
	}
	if err := chatid.Validate(p.ChatID); err != nil {
		errs = append(errs, fmt.Errorf("chatId: %s", err.Error()))
	}
	if p.Timestamp == 0 {
		errs = append(errs, errors.New("timestamp: required"))
	}
	if p.ReceiverUserID == "" {
		errs = append(errs, errors.New("receiverUserId: required"))
	} else if !domainuuid.IsValidV7(p.ReceiverUserID) {
		errs = append(errs, fmt.Errorf("receiverUserId: must be a valid uuidv7 (got %q)", p.ReceiverUserID))
	}
	if p.ReplyToMessageID != "" && !domainuuid.IsValidV7(p.ReplyToMessageID) {
		errs = append(errs, fmt.Errorf("replyToMessageId: must be a valid uuidv7 (got %q)", p.ReplyToMessageID))
	}

	return errors.Join(errs...)
}

// validateEnvelopes is Layer 2: presence, count cap, per-envelope
// structure. Indexed field paths (`envelopes[N].field`) so
// server-side diagnostics can locate the offending entry.
//
// Notable:
//   - When the count exceeds MaxEnvelopesPerMessage we record the
//     over-cap violation AND still iterate the slice — diagnostics
//     surface count AND structure issues at once rather than peeling
//     them off across retries.
//   - IsSenderCompanion is a bool — both values are valid here; the
//     self-chat rule (all must be true) lives in
//     validateSelfChatEnvelopes.
//   - Validation does NOT enforce the companion/receiver
//     DISTRIBUTION for normal chats. Zero companion envelopes
//     (sender has only one device) or zero receiver envelopes
//     (edge case) are structurally valid; the dispatchers handle
//     empty subsets gracefully.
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
		} else if !domainuuid.IsValidV7(e.DeviceID) {
			errs = append(errs, fmt.Errorf("envelopes[%d].deviceId: must be a valid uuidv7 (got %q)", i, e.DeviceID))
		}
		if err := domainciphertext.Validate(e.Ciphertext); err != nil {
			errs = append(errs, fmt.Errorf("envelopes[%d].ciphertext: %s", i, err.Error()))
		}
	}

	return errors.Join(errs...)
}

// validateSelfChatEnvelopes rejects receiver-side envelopes
// (isSenderCompanion == false) when the sender is messaging
// themselves. In a self chat every ciphertext targets the sender's
// own devices, so all envelopes must be companions.
func validateSelfChatEnvelopes(p directmessage.DirectChatMessagePayload, senderUserID string) error {
	if senderUserID == "" || senderUserID != p.ReceiverUserID {
		return nil
	}
	var errs []error
	for i, e := range p.Envelopes {
		if !e.IsSenderCompanion {
			errs = append(errs, fmt.Errorf("envelopes[%d].isSenderCompanion: must be true for self chat", i))
		}
	}
	return errors.Join(errs...)
}

// ─── Per-MessageType strategy stubs ───────────────────────────────
//
// All nine return nil today. Each stub is the future home of one
// MessageType's specific rules. Filling in (say) imageStrategy
// later is a one-file change — the validator, the registry, and
// the other eight stubs stay untouched.

type textStrategy struct{}

func (textStrategy) MessageType() chat.MessageType                         { return chat.MessageTypeText }
func (textStrategy) Validate(directmessage.DirectChatMessagePayload) error { return nil }

type imageStrategy struct{}

func (imageStrategy) MessageType() chat.MessageType                         { return chat.MessageTypeImage }
func (imageStrategy) Validate(directmessage.DirectChatMessagePayload) error { return nil }

type videoStrategy struct{}

func (videoStrategy) MessageType() chat.MessageType                         { return chat.MessageTypeVideo }
func (videoStrategy) Validate(directmessage.DirectChatMessagePayload) error { return nil }

type audioStrategy struct{}

func (audioStrategy) MessageType() chat.MessageType                         { return chat.MessageTypeAudio }
func (audioStrategy) Validate(directmessage.DirectChatMessagePayload) error { return nil }

type documentStrategy struct{}

func (documentStrategy) MessageType() chat.MessageType                         { return chat.MessageTypeDocument }
func (documentStrategy) Validate(directmessage.DirectChatMessagePayload) error { return nil }

type voiceStrategy struct{}

func (voiceStrategy) MessageType() chat.MessageType                         { return chat.MessageTypeVoice }
func (voiceStrategy) Validate(directmessage.DirectChatMessagePayload) error { return nil }

type locationStrategy struct{}

func (locationStrategy) MessageType() chat.MessageType                         { return chat.MessageTypeLocation }
func (locationStrategy) Validate(directmessage.DirectChatMessagePayload) error { return nil }

type cameraVideoStrategy struct{}

func (cameraVideoStrategy) MessageType() chat.MessageType                         { return chat.MessageTypeCameraVideo }
func (cameraVideoStrategy) Validate(directmessage.DirectChatMessagePayload) error { return nil }

type callStrategy struct{}

func (callStrategy) MessageType() chat.MessageType                         { return chat.MessageTypeCall }
func (callStrategy) Validate(directmessage.DirectChatMessagePayload) error { return nil }
