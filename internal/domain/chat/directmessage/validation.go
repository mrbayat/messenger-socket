// Package directmessage holds the domain types and interfaces for the
// DIRECT_MESSAGE_SEND validation layer. Pure Go — no infrastructure
// imports.
//
// This package describes only the shape of an inbound direct-chat
// message payload and the structured validator contract. Business
// rules (recipient existence, blocking, persistence, fan-out) live
// in future phases and explicitly DO NOT touch this package.
package directmessage

import "github.com/matfa/api-gateway-websocket/internal/domain/chat"

// MaxDevicesPerMessage caps the per-message device count. A direct
// chat message ships one ciphertext per recipient device; six is the
// hard ceiling we accept from clients today (a future phase can
// promote this to config if product needs different ceilings per
// chat type).
const MaxDevicesPerMessage = 6

// DeviceCiphertext is the per-device payload — one entry per
// receiver device. Both fields are required.
type DeviceCiphertext struct {
	ReceiverDeviceID string `json:"receiverDeviceId"`
	Ciphertext       string `json:"ciphertext"`
}

// DirectChatMessagePayload is the inbound wire shape for
// DIRECT_MESSAGE_SEND. JSON tags use lowerCamelCase to match the
// cross-platform producer contract.
//
// Zero-value defaults handle the optional fields without an explicit
// Normalize() step: IsForward defaults to false and
// ReplyToMessageID defaults to "" — both are exactly what the spec
// asks for. Adding a Normalize() that "sets defaults" would be a
// no-op masquerading as a step.
type DirectChatMessagePayload struct {
	MessageID        string             `json:"messageId"`
	MessageType      chat.MessageType   `json:"messageType"`
	ReplyToMessageID string             `json:"replyToMessageId,omitempty"`
	IsForward        bool               `json:"isForward,omitempty"`
	ChatID           string             `json:"chatId"`
	Timestamp        int64              `json:"timestamp"`
	ReceiverUserID   string             `json:"receiverUserId"`
	Devices          []DeviceCiphertext `json:"devices"`
}

// Error codes are STABLE, machine-readable identifiers the client
// uses to branch on. Human-readable rendering happens client-side
// (or in a future presentation layer) — Message is hint-only and
// MUST NOT be localized here.
const (
	ErrCodeRequired      = "REQUIRED"
	ErrCodeInvalidEnum   = "INVALID_ENUM"
	ErrCodeTooMany       = "TOO_MANY"
	ErrCodeInvalidStruct = "INVALID_STRUCT"
)

// ValidationError is one structured violation. Field is a JSON-path-
// like identifier (e.g., "messageId", "devices[2].ciphertext") so
// clients can map errors back to their input forms cleanly.
type ValidationError struct {
	Field   string `json:"field"`
	Code    string `json:"code"`
	Message string `json:"message"`
}

// ValidationErrorResponse is the outbound wire shape on validation
// failure for DIRECT_MESSAGE_SEND.
//
// Wire-shape note: this event emits a top-level errors[] field —
// distinct from the project's standard response envelope
// (ResponsePayload[T]) which wraps payloads inside a `data` field.
// This deviation is per the DIRECT_MESSAGE_SEND spec's explicit
// requirement that the client receives the structured errors at
// the top level. The handler bypasses response.Error for this one
// event and emits ValidationErrorResponse directly.
type ValidationErrorResponse struct {
	Event  string            `json:"event"`
	Status string            `json:"status"` // always "error"
	Errors []ValidationError `json:"errors"`
}

// DirectMessageSendValidator is the application-side abstraction
// over the structural validation pipeline. Returns an empty (or
// nil) slice on success, a populated slice on failure. The slice
// return — rather than `error` — is intentional: it lets the
// validator accumulate multiple errors per call (the spec's
// fail-fast-per-layer interpretation) without losing them to a
// single Error()/Wrap() value.
//
// Validation is a pure function: no context.Context parameter, no
// I/O, no business-state lookups. If a future phase needs receiver-
// existence checks or blocked-user checks, those land in a separate
// service composed AFTER this validator — never inside it.
type DirectMessageSendValidator interface {
	Validate(p DirectChatMessagePayload) []ValidationError
}

// MessageTypeStrategy is the per-MessageType extension point.
// Strategies declare which type they handle and contribute
// type-specific errors on top of the common rules. For this phase
// every strategy is a no-op stub; future phases (e.g., "image
// messages require a caption ≤ 1024 chars") slot in by changing
// exactly one strategy's Validate body.
type MessageTypeStrategy interface {
	MessageType() chat.MessageType
	Validate(p DirectChatMessagePayload) []ValidationError
}
