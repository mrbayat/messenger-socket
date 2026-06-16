package directmessage

import (
	"context"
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
	// the server-side first-delivery side effect (sender notify via
	// DIRECT_MESSAGE_DELIVERED_CONFIRM broadcast) runs on the first
	// such ack from a given user.
	AckTypeDelivered AckType = "DELIVERED"

	// AckTypeSeen marks a "user viewed the message" ack. Reserved
	// for the SEEN-receipts phase; not wired in this phase. Listed
	// here so the namespace is visible and future additions land
	// alongside without a new file.
	AckTypeSeen AckType = "SEEN"
)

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
//
// BATCH: MessageIDs carries the full set of messages this ack covers
// (one event acks N messages → one Redis round-trip, one fanout).
// MessageID is a ROLLOUT-COMPAT shim for pre-batch clients that still
// send a single `messageId`; decode() folds it into a one-element
// MessageIDs when MessageIDs is empty. New clients send `messageIds`.
type DirectChatDeliveredAckPayload struct {
	ChatID     string   `json:"chatId"`
	SenderID   string   `json:"senderId"`
	MessageIDs []string `json:"messageIds"`

	// MessageID is the legacy single-message field. Accepted during
	// rollout only; folded into MessageIDs by decode(). Do not read it
	// in business logic — branch on MessageIDs.
	MessageID string `json:"messageId"`
}

// DirectMessageDeliveredAckEcho is the local-ACK round-trip the
// gateway emits back to the originating socket on every ack —
// first-delivery or duplicate. It's a structural protocol property:
// the client always gets a server response, so its retry logic
// doesn't have to distinguish "I'm being silently dropped" from
// "server already saw this."
//
// BATCH: echoes the FULL request list (every messageId the client
// asked to ack), NOT just the first-delivered subset — it confirms
// receipt of the whole batch.
type DirectMessageDeliveredAckEcho struct {
	ChatID     string   `json:"chatId"`
	MessageIDs []string `json:"messageIds"`
}

// DirectMessageDeliveredConfirmEvent is the LEGACY broadcast shape
// for the first-delivery sender-confirmation. RETIRED at the
// substrate-migration: the new flow dispatches per-device via
// EventDispatcher (one device_seq per sender device, Kafka-
// persisted, replayable) and the wire payload now carries an
// additional `deviceEventSeq` field — see
// internal/application/service/directmessagedeliveredconfirm/wire.go::
// DirectMessageDeliveredConfirmWirePayload for the live wire shape.
//
// Kept here as a typed reference of the pre-migration wire field
// set (chatId / messageId / userId / deviceId / status — all five
// preserved verbatim in the new wire payload; only deviceEventSeq
// was added). Unused at runtime; safe to delete in a follow-up
// once the cross-team contract diff has been confirmed.
type DirectMessageDeliveredConfirmEvent struct {
	ChatID    string  `json:"chatId"`
	MessageID string  `json:"messageId"`
	UserID    string  `json:"userId"`
	DeviceID  string  `json:"deviceId"`
	Status    AckType `json:"status"`
}

// DeliveredConfirmDispatchInput is the input the DELIVERED_ACK
// handler hands to DirectMessageDeliveredConfirmDispatcher.Dispatch
// on first-delivery. The dispatcher uses these fields to:
//
//   - Resolve the sender's target devices via UserDeviceQueryService.
//     GetOtherUserDeviceIDs(SenderID, ReceiverDeviceID) — the
//     ReceiverDeviceID exclusion is a no-op in the normal cross-user
//     case (the receiver's device isn't in the sender's device list)
//     and correctly excludes the originator in the self-message
//     edge case (sender == receiver).
//   - Build the per-device payload that reaches each sender device's
//     UserDevice room via EventDispatcher.
//
// All fields required; the dispatcher does not re-validate (the
// handler upstream validated the inbound DTO + the session).
type DeliveredConfirmDispatchInput struct {
	// SenderID is the ORIGINAL SENDER's userId. Target of the
	// fanout (every device of this user receives the confirm,
	// modulo the ReceiverDeviceID exclusion in the self-message
	// edge case).
	SenderID string

	// ReceiverUserID is the user whose device acked the delivery.
	// Goes into the wire payload's `userId` field — preserving the
	// pre-substrate contract.
	ReceiverUserID string

	// ReceiverDeviceID is the specific device that acked.
	// Two roles:
	//   1. Wire payload's `deviceId` field (pre-substrate contract).
	//   2. Exclusion argument to GetOtherUserDeviceIDs — no-op when
	//      ReceiverUserID != SenderID; correctly excludes the
	//      originator when sender == receiver (self-message).
	ReceiverDeviceID string

	// ChatID identifies the conversation; MessageIDs is the batch of
	// first-delivered messages being confirmed (the dispatcher fans
	// out ONE confirm carrying the whole list, allocating device_seq
	// once per device — not once per message).
	ChatID     string
	MessageIDs []string

	// Status is the AckType ("DELIVERED" today; "SEEN" later if
	// the same dispatcher backs the SEEN confirm).
	Status AckType
}

// DirectMessageDeliveredConfirmDispatcher fans the first-delivery
// confirmation out to the ORIGINAL SENDER's devices via the
// device-event substrate (EventDispatcher → per-device device_seq
// → Kafka persistence via device-event-store → UserDevice room
// emit). Replaces the legacy direct UserPersonal(senderID) broadcast.
//
// Sibling of DirectMessageDeleteForMeSyncDispatcher /
// DirectMessageClearSyncDispatcher / etc. — same substrate-migration
// shape: domain interface owned here, implementation in
// internal/application/service/directmessagedeliveredconfirm/,
// fire-and-forget Dispatch contract, per-device failure isolation
// inside the substrate.
//
// Dispatch is best-effort: returns nil for every handled outcome
// (zero target devices, gRPC/device-resolution failure logged +
// continued, per-device emit failure logged + continued by the
// substrate). The DELIVERED_ACK handler's flow MUST NOT break on
// confirm failure — the receiver's ack was processed; the sender-
// side UI sync is a companion-effect best-effort.
type DirectMessageDeliveredConfirmDispatcher interface {
	Dispatch(ctx context.Context, in DeliveredConfirmDispatchInput) error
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
	//     first-delivery side effects (sender broadcast).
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

	// MarkFirstBatch atomically claims first-ack status for a BATCH of
	// messageIDs for the (ackType, chatID, userID) tuple, in a SINGLE
	// Redis round-trip. Returns a mask index-aligned with messageIDs:
	// true = first ack for that message (caller broadcasts), false =
	// duplicate (other device / retry / intra-batch repeat — skip).
	//
	// The mask is positional: firstMask[i] corresponds to
	// messageIDs[i], so callers MUST NOT reorder messageIDs between
	// the call and consuming the mask. An empty messageIDs slice
	// returns (nil, nil) without touching Redis.
	//
	// This is the single source of truth for first-ack idempotency:
	// MarkFirst is the one-element special case and routes through the
	// same hash key, so single-message and batch acks for the same
	// message dedup against each other. Same TTL-bounded semantics as
	// MarkFirst; only freshly-inserted markers get the TTL (a duplicate
	// does not refresh the window). A transient Redis failure returns a
	// non-nil error — surfaced as INTERNAL_SERVER_ERROR; the client
	// retries.
	MarkFirstBatch(
		ctx context.Context,
		ackType AckType,
		chatID, userID string,
		messageIDs []string,
	) (firstMask []bool, err error)
}
