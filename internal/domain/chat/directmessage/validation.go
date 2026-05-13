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

// Wire-level status values carried at the top of every outbound
// envelope for DIRECT_MESSAGE_SEND (success and failure share this
// discriminator). Case-sensitive lowercase per spec — clients
// exact-match these.
const (
	StatusSuccess = "success"
	StatusError   = "error"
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

// ─── Success-path acknowledgment (server enrichment) ─────────────
//
// On successful validation the gateway emits a synchronous
// acknowledgment ONLY to the originating socket — not the user's
// personal room. The ack carries a server-generated messageId
// (UUIDv7), a time-bucket computed from the message timestamp, and
// the client's original messageId preserved as clientMessageId so
// the client can correlate its optimistic-send entry with the
// server's authoritative record.

// DirectMessageSendResponseData is the payload nested under `data`
// in the success envelope.
//
// Field-mapping invariants:
//   - MessageID is the SERVER's UUIDv7, generated exactly once per
//     request via MessageIDGenerator.NewMessageID().
//   - ClientMessageID is the CLIENT's original messageId, copied
//     unchanged from the inbound payload. Swapping these two is
//     silent and wrong: the client can no longer match its
//     optimistic-send record with the server's authoritative id.
//   - Bucket is the day-index computed by BucketCalculator.BucketFor.
type DirectMessageSendResponseData struct {
	ChatID          string `json:"chatId"`
	MessageID       string `json:"messageId"`
	Bucket          int64  `json:"bucket"`
	ClientMessageID string `json:"clientMessageId"`
}

// DirectMessageSendResponseEnvelope is the outbound wire shape on
// validation success. Structurally parallel to
// ValidationErrorResponse — both share the {event, status, ...}
// top-level discriminator — but the payload key differs (`data`
// vs `errors`). Two small types are cleaner than one fused type
// with mutually-exclusive fields.
type DirectMessageSendResponseEnvelope struct {
	Event  string                        `json:"event"`
	Status string                        `json:"status"`
	Data   DirectMessageSendResponseData `json:"data"`
}

// MessageIDGenerator produces server-side message identifiers.
// The canonical implementation is UUIDv7 (RFC 9562) — time-ordered,
// k-sortable, B-tree-friendly. The interface exists so future
// alternatives (test doubles, ULID, snowflake) can be swapped in
// without touching the application layer.
type MessageIDGenerator interface {
	NewMessageID() string
}

// BucketCalculator partitions messages into time buckets for storage
// layout and downstream queries. The bucket is the floor of (seconds
// since epoch / seconds-per-day) — i.e., the day index. The input
// timestamp is auto-detected as ms or s based on the threshold
// 1e12 (replicating the upstream JS reference's behaviour exactly
// so buckets line up across services).
type BucketCalculator interface {
	BucketFor(timestamp int64) int64
}

// DirectMessageSendResponseBuilder assembles the success-path
// envelope. Single method, called exactly ONCE per request — the
// generator's NewMessageID() and the calculator's BucketFor() are
// each invoked once inside Build; any retry path would correctly
// produce a NEW message id because retries represent new requests
// in this phase (no idempotency yet).
type DirectMessageSendResponseBuilder interface {
	Build(p DirectChatMessagePayload) DirectMessageSendResponseEnvelope
}
