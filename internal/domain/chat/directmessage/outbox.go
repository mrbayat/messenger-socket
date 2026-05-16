package directmessage

import (
	"github.com/matfa/api-gateway-websocket/internal/domain/chat"
)

// TopicDirectMessages is the Kafka topic name that the outbox
// processor publishes direct-message rows to. The string is the
// cross-service contract — every downstream consumer (delivery
// tracking, persistent storage, push notifications) subscribes to
// this exact value. Treated as a domain constant rather than a
// config knob because changing it is a coordinated multi-service
// rollout, not a per-environment tweak.
const TopicDirectMessages = "direct-messages"

// DirectMessageOutboxPayload is the durable form of a sent direct
// message — the body of one outbox_messages row, serialised as JSON
// and stored in the JSONB `payload` column. The outbox processor
// will read this verbatim and publish it (or wrap it in the
// standard envelope) to TopicDirectMessages in a future phase;
// downstream consumers (delivery tracking, message storage, push
// notifications) consume this exact shape.
//
// Field set is INTENTIONALLY narrower than the inbound DTO. Two
// fields are absent on purpose:
//
//   - No `bucket`: bucket is sender-ack-only — it lets the sender's
//     client index the message locally. The outbox payload is what
//     downstream consumers see; they compute their own buckets from
//     Timestamp if they need one (same pattern as the receiver's
//     DirectMessageDeliveredEvent).
//
//   - No `clientMessageId`: that field is sender-internal
//     optimistic-send correlation state. Persisting it through the
//     outbox would leak it to every downstream service, which has
//     no business knowing the sender's local id.
//
// `Envelopes` carries ALL ciphertexts from the validated input — one
// entry per target device, spanning BOTH the receiver's devices
// (IsSenderCompanion == false) AND the sender's own companion
// devices (IsSenderCompanion == true). The outbox stores the full
// array so downstream Kafka consumers get the complete multi-device
// picture; consumers that only care about one kind filter on
// IsSenderCompanion themselves.
type DirectMessageOutboxPayload struct {
	MessageID        string            `json:"messageId"`
	MessageType      chat.MessageType  `json:"messageType"`
	ReplyToMessageID string            `json:"replyToMessageId,omitempty"`
	IsForward        bool              `json:"isForward,omitempty"`
	ChatID           string            `json:"chatId"`
	Timestamp        int64             `json:"timestamp"`
	ReceiverUserID   string            `json:"receiverUserId"`
	SenderUserID     string            `json:"senderUserId"`
	Envelopes        []MessageEnvelope `json:"envelopes"`
}
