package directmessage

import (
	"context"
	"time"
)

// AckType discriminates the kind of message acknowledgement. Today
// only AckTypeDelivered is wired; AckTypeSeen is reserved for the
// SEEN-receipts phase.
//
// The MessageAckTracker service is parameterized by this enum so
// adding SEEN later requires only:
//
//   - A new constant on this enum.
//   - A new event-name constant in domain/event.
//   - A new handler that mirrors the DELIVERED one, passing
//     AckTypeSeen to MarkFirst.
//
// ZERO new tracker services, ZERO duplicated logic. Each AckType
// has its own Redis-key namespace (see keys.MessageAckMarker) so
// DELIVERED and SEEN markers coexist independently for the same
// message — receiving a SEEN does NOT erase the DELIVERED marker,
// and vice versa.
//
// JSON encoding is the uppercase string (the constant value). The
// Redis key uses lowercase for cosmetic consistency — that's a
// pure presentation choice inside keys.MessageAckMarker and does
// not affect the wire shape.
type AckType string

const (
	// AckTypeDelivered marks a "device received the message" ack.
	// The receiver's device emitted DIRECT_MESSAGE_DELIVERED_ACK;
	// the server-side first-delivery side effects (sender notify +
	// outbox) run on the first such ack from a given user.
	AckTypeDelivered AckType = "DELIVERED"

	// AckTypeSeen marks a "user viewed the message" ack. Reserved
	// for the SEEN-receipts phase; not wired in this phase. Listed
	// here so the namespace is visible and future additions land
	// alongside without a new file.
	AckTypeSeen AckType = "SEEN"
)

// TopicDirectMessageAcks is the Kafka topic name the outbox processor
// publishes message-ack rows to. Both AckTypeDelivered (today) and
// AckTypeSeen (future) write to the same topic; downstream consumers
// branch on the row's payload.Status field.
const TopicDirectMessageAcks = "direct-message-acks"

// DirectChatDeliveredAckPayload is the INBOUND DTO for the
// DIRECT_MESSAGE_DELIVERED_ACK event. The receiver's device echoes
// these fields from the message it just received and is now
// acking. All four are required; the validator rejects on any
// missing field (and the client sees only the categorical
// BAD_REQUEST per the error-standardization protocol).
//
// SenderID is the user who SENT the original message (NOT the
// receiver who's acking) — needed so the gateway knows whose
// personal room to broadcast DELIVERED_CONFIRM into.
type DirectChatDeliveredAckPayload struct {
	ChatID    string `json:"chatId"`
	SenderID  string `json:"senderId"`
	Bucket    int64  `json:"bucket"`
	MessageID string `json:"messageId"`
}

// DirectMessageDeliveredAckEcho is the local-ACK round-trip the
// gateway emits back to the originating socket on every ack —
// first-delivery or duplicate. It's a structural protocol property:
// the client always gets a server response, so its retry logic
// doesn't have to distinguish "I'm being silently dropped" from
// "server already saw this."
type DirectMessageDeliveredAckEcho struct {
	ChatID    string `json:"chatId"`
	MessageID string `json:"messageId"`
}

// DirectMessageDeliveredConfirmEvent is the broadcast to the original
// SENDER's personal room on first-delivery. Reaches every device the
// sender has connected; each device's UI renders "✓✓ delivered" (or
// equivalent) for the message.
//
// UserID + DeviceID together identify which receiver-device acked —
// useful for the sender's UI if it wants per-device granularity.
// Status carries the AckType ("DELIVERED" today, "SEEN" later when
// the same broadcast shape is reused).
type DirectMessageDeliveredConfirmEvent struct {
	ChatID    string  `json:"chatId"`
	MessageID string  `json:"messageId"`
	UserID    string  `json:"userId"`
	DeviceID  string  `json:"deviceId"`
	Bucket    int64   `json:"bucket"`
	Status    AckType `json:"status"`
}

// MessageAckOutboxPayload is the durable record of one
// acknowledgement, persisted as JSON in the outbox row's payload
// column under TopicDirectMessageAcks. Downstream consumers
// (notification service, analytics, delivery-stats pipeline)
// consume this verbatim.
//
// AcknowledgedAt is the SERVER-RECEIVE time (time.Now().UTC()),
// NOT a client-supplied value — downstream analytics depending on
// delivery latency cannot trust client clocks.
type MessageAckOutboxPayload struct {
	ChatID         string    `json:"chatId"`
	MessageID      string    `json:"messageId"`
	DeviceID       string    `json:"deviceId"`
	UserID         string    `json:"userId"`
	Bucket         int64     `json:"bucket"`
	Status         AckType   `json:"status"`
	AcknowledgedAt time.Time `json:"acknowledgedAt"`
}

// DirectMessageDeliveredAckValidator is the application-side
// abstraction over the inbound-DTO validation pipeline. Returns nil
// if the payload is valid, or a non-nil error composing every
// per-field violation via errors.Join.
//
// The returned error is for INTERNAL use only — observability /
// logs / metrics. Callers MUST NOT forward it to the wire; the
// client receives only the categorical BAD_REQUEST via
// SocketErrorResponder. Same security boundary as the other
// validators in this codebase.
type DirectMessageDeliveredAckValidator interface {
	Validate(p DirectChatDeliveredAckPayload) error
}

// MessageAckTracker manages the distributed idempotency state for
// message acknowledgements. The MarkFirst operation is the only
// state transition: it atomically checks whether this
// (ackType, chatID, messageID, userID) tuple has been recorded
// before, and if not, records it with a TTL.
//
// Designed to support BOTH AckTypeDelivered and AckTypeSeen via the
// ackType parameter — same service, same Redis primitive, different
// key namespace. Adding SEEN later is a new handler call site, not
// a new tracker.
//
// CRITICAL: MarkFirst is a SINGLE method that combines the check
// and the mark. There is intentionally NO separate IsFirst + Mark
// pair — that would be a TOCTOU race: two devices racing through
// IsFirst could both see "first", then both run side effects.
// MarkFirst's atomicity (Redis SET NX EX) is what makes the
// idempotency correct.
type MessageAckTracker interface {
	// MarkFirst atomically records that userID has acknowledged
	// messageID in chatID with ackType. Returns:
	//
	//   - (true, nil) — first ack: caller SHOULD perform
	//     first-delivery side effects (sender broadcast + outbox).
	//
	//   - (false, nil) — duplicate ack: caller SHOULD skip side
	//     effects. The local ACK echo to the originating socket
	//     fires regardless (it's not gated by MarkFirst).
	//
	//   - (_, err) — transient Redis failure. The caller surfaces
	//     this as INTERNAL_SERVER_ERROR; the client retries.
	//
	// The TTL on the marker is bounded — see the implementation's
	// configured constant (2 days). After expiry, a fresh ack
	// from the same user is treated as "first" again — a
	// deliberate trade-off: TTL-bounded idempotency covers
	// typical client-retry windows; an unbounded marker would
	// accumulate Redis keys forever.
	MarkFirst(
		ctx context.Context,
		ackType AckType,
		chatID, messageID, userID string,
	) (firstDelivery bool, err error)
}
