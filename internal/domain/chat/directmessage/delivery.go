package directmessage

import (
	"context"

	"socket-gateway-service/internal/domain/chat"
)

// DirectMessageDeliveredEvent is the per-device delivery payload
// — the body of the DIRECT_MESSAGE_DELIVERED socket event. Every
// device of the receiver gets ONE of these, with identical fields
// across devices EXCEPT Ciphertext: that field is the device's own
// end-to-end-encrypted blob and varies per device.
//
// JSON tags use lowerCamelCase to match the cross-platform contract.
//
// Bucket is the same server-computed day-index that appears on the
// sender's ack (DirectMessageSendResponseData.Bucket). The receiver
// receives it verbatim so it can index the message locally without
// recomputing from Timestamp — keeping sender and receiver clients
// on a single authoritative bucket value.
//
// Notable: there is NO clientMessageId field here. The receiver
// has no business knowing the sender's local optimistic-send id —
// that is sender-internal correlation state. Leaking it would be
// privacy noise.
type DirectMessageDeliveredEvent struct {
	MessageID        string           `json:"messageId"`
	MessageType      chat.MessageType `json:"messageType"`
	ReplyToMessageID string           `json:"replyToMessageId,omitempty"`
	IsForward        bool             `json:"isForward,omitempty"`
	ChatID           string           `json:"chatId"`
	Bucket           int64            `json:"bucket"`
	Timestamp        int64            `json:"timestamp"`
	ReceiverUserID   string           `json:"receiverUserId"`
	SenderUserID     string           `json:"senderUserId"`
	Ciphertext       string           `json:"ciphertext"`
}

// DeliveryDispatchInput is the dispatcher's input — everything
// needed to build per-device payloads, decoupled from the inbound
// DTO. The dispatcher does NOT care about validation-only fields
// (e.g., the upstream MessageID from DirectChatMessagePayload —
// that becomes the sender's clientMessageId in the ack; the
// MessageID HERE is the server-generated UUIDv7 from the response
// builder, reused so receiver and sender correlate by the same id).
type DeliveryDispatchInput struct {
	// MessageID is the SERVER-generated UUIDv7 produced by the
	// response builder (DirectMessageSendResponseData.MessageID).
	// Reused unchanged so the receiver and the sender's ack
	// correlate by one id. The dispatcher MUST NOT regenerate it.
	MessageID        string
	MessageType      chat.MessageType
	ReplyToMessageID string
	IsForward        bool
	ChatID           string
	// Bucket mirrors envelope.Data.Bucket — passed through verbatim
	// so the per-device DIRECT_MESSAGE_DELIVERED payload carries the
	// same authoritative bucket the sender already saw on its ack.
	Bucket         int64
	Timestamp      int64
	ReceiverUserID string
	SenderUserID   string
	// Envelopes are the per-device ciphertexts already validated
	// upstream (count within Min/MaxEnvelopesPerMessage, each
	// entry has non-empty deviceId and ciphertext).
	//
	// The dispatcher receives the FULL slice — receiver envelopes
	// AND sender-companion envelopes interleaved — and filters
	// internally: this dispatcher iterates only IsSenderCompanion
	// == false envelopes (routes them to receiver device rooms);
	// the sibling SenderDeviceSyncDispatcher handles the inverse.
	// Both dispatchers seeing the full slice and filtering in their
	// own loops is zero-allocation routing (no intermediate
	// partitioned slices on the hot path).
	Envelopes []MessageEnvelope
}

// DirectMessageDeliveryDispatcher fans out a DIRECT_MESSAGE_DELIVERED
// event to each of the receiver's devices, with that device's
// specific ciphertext, targeted at that device's per-device room.
//
// Best-effort contract: per-device emit failures are isolated
// inside the implementation (logged/metricked but not propagated).
// The dispatcher returns nil in the steady state; a non-nil return
// is reserved for genuinely unexpected failures that the upstream
// handler-wrapper (WithErrorRecovery) should translate into
// INTERNAL_SERVER_ERROR for the sender. A single device's
// transient adapter blip is NOT such a failure — receivers'
// long-tail recovery is handled by the offline-sync TODO inside
// the implementation.
type DirectMessageDeliveryDispatcher interface {
	Dispatch(ctx context.Context, in DeliveryDispatchInput) error
}
