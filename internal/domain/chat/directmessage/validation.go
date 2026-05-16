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

// Envelope-count bounds. A direct chat message ships one ciphertext
// per target device — both receiver devices AND the sender's own
// companion devices, discriminated per envelope by IsSenderCompanion.
// Six is the hard total ceiling (the cap is across both kinds, not
// per-kind). A future phase can promote these to config if product
// needs different ceilings.
const (
	MinEnvelopesPerMessage = 1
	MaxEnvelopesPerMessage = 6
)

// MessageEnvelope is a per-device end-to-end-encrypted message blob.
// One DIRECT_MESSAGE_SEND carries multiple envelopes — one per
// target device, spanning BOTH the receiver's devices AND the
// sender's own companion devices.
//
// IsSenderCompanion discriminates routing:
//
//   - false → this envelope is for a RECEIVER device. Routed to
//     user:room:{receiverUserId}:device:{deviceId}.
//   - true  → this envelope is for one of the SENDER's OWN other
//     devices (multi-device sync). Routed to
//     user:room:{senderUserId}:device:{deviceId}.
//
// The DeviceID field is direction-NEUTRAL — its semantic meaning
// (receiver-device-id vs. sender-companion-device-id) depends on
// IsSenderCompanion. The old DeviceCiphertext type had a
// receiver-only ReceiverDeviceID name; the new field is renamed
// to reflect that the device ID's owner is one of two possible
// users.
type MessageEnvelope struct {
	IsSenderCompanion bool   `json:"isSenderCompanion"`
	DeviceID          string `json:"deviceId"`
	Ciphertext        string `json:"ciphertext"`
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
	MessageID        string            `json:"messageId"`
	MessageType      chat.MessageType  `json:"messageType"`
	ReplyToMessageID string            `json:"replyToMessageId,omitempty"`
	IsForward        bool              `json:"isForward,omitempty"`
	ChatID           string            `json:"chatId"`
	Timestamp        int64             `json:"timestamp"`
	ReceiverUserID   string            `json:"receiverUserId"`
	Envelopes        []MessageEnvelope `json:"envelopes"`
}

// StatusSuccess is the wire-level status carried in the success
// envelope. Error responses use a separate envelope (the centralised
// SocketErrorEnvelope under domain/socketio) — no StatusError
// constant lives here because no error path in this package builds
// its own envelope anymore.
const StatusSuccess = "success"

// DirectMessageSendValidator is the application-side abstraction
// over the structural validation pipeline. Returns nil if the
// payload is valid, or a non-nil error describing why it was
// rejected.
//
// The returned error is for INTERNAL use only — observability,
// logs, metrics. Callers MUST NOT forward it to the client; the
// wire-level error response is the centralised
// SocketErrorEnvelope (event: BAD_REQUEST, data: {}). This split
// is the security boundary: the validator can carry detailed
// internal reasoning, the client sees only the categorical
// "bad request" signal.
//
// Multiple field violations are composed with errors.Join inside
// the implementation; the error is still a single value the
// caller branches on as nil / non-nil.
//
// Validation is a pure function: no context.Context parameter, no
// I/O, no business-state lookups. If a future phase needs
// receiver-existence checks or blocked-user checks, those land in
// a separate service composed AFTER this validator — never
// inside it.
type DirectMessageSendValidator interface {
	Validate(p DirectChatMessagePayload) error
}

// MessageTypeStrategy is the per-MessageType extension point.
// Strategies declare which type they handle and contribute
// type-specific errors on top of the common rules. For this phase
// every strategy is a no-op stub; future phases (e.g., "image
// messages require a caption ≤ 1024 chars") slot in by changing
// exactly one strategy's Validate body.
type MessageTypeStrategy interface {
	MessageType() chat.MessageType
	Validate(p DirectChatMessagePayload) error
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
// validation success. Error responses use the centralised
// SocketErrorEnvelope (under domain/socketio); the success envelope
// is the only direct-message-specific outbound shape. The
// top-level discriminator ({event, status, data}) mirrors every
// other response envelope in the gateway.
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
