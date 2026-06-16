package directmessage

import "context"

// DirectChatSeenAckPayload is the INBOUND DTO for the
// DIRECT_MESSAGE_SEEN_ACK event. The wire shape is identical to
// DirectChatDeliveredAckPayload — both are receiver-acking-server
// events with the same four fields — but the type is kept separate
// so future product divergence (e.g., SEEN gaining a client-side
// seenAt timestamp) lands on one type without touching the other.
//
// All four fields are required; the validator rejects on any
// missing field and the client sees the categorical BAD_REQUEST
// (data: {}) via the standardized SocketErrorResponder.
//
// SenderID is the user who SENT the original message — the gateway
// uses it to compute the personal-room target of the SEEN broadcast.
//
// BATCH: MessageIDs carries the full set of messages this ack covers
// (one event acks N messages → one Redis round-trip, one fanout).
// MessageID is a ROLLOUT-COMPAT shim for pre-batch clients that still
// send a single `messageId`; decode() folds it into a one-element
// MessageIDs when MessageIDs is empty. New clients send `messageIds`.
type DirectChatSeenAckPayload struct {
	ChatID     string   `json:"chatId"`
	SenderID   string   `json:"senderId"`
	MessageIDs []string `json:"messageIds"`

	// MessageID is the legacy single-message field. Accepted during
	// rollout only; folded into MessageIDs by decode(). Do not read it
	// in business logic — branch on MessageIDs.
	MessageID string `json:"messageId"`
}

// DirectMessageSeenAckEcho is the local-ACK round-trip the gateway
// emits back to the originating socket on every SEEN ack — first or
// duplicate. Structural protocol property: the client always gets a
// server response, so its retry logic doesn't have to distinguish
// "I'm being silently dropped" from "server already saw this."
//
// Same shape as DirectMessageDeliveredAckEcho; kept as a distinct
// type for the same reason as the inbound DTO — semantically two
// events, even when the wire shape currently matches.
//
// BATCH: echoes the FULL request list (every messageId the client
// asked to ack), NOT just the first-seen subset — it confirms receipt
// of the whole batch.
type DirectMessageSeenAckEcho struct {
	ChatID     string   `json:"chatId"`
	MessageIDs []string `json:"messageIds"`
}

// DirectMessageSeenEvent is the LEGACY broadcast shape for the
// first-seen sender notification. RETIRED at the substrate-
// migration: the new flow dispatches per-device via EventDispatcher
// (one device_seq per sender device, Kafka-persisted, replayable)
// and the wire payload now carries an additional `deviceEventSeq`
// field — see
// internal/application/service/directmessageseen/wire.go::
// DirectMessageSeenWirePayload for the live wire shape.
//
// Kept here as a typed reference of the pre-migration wire field
// set (chatId / messageId — both preserved verbatim in the new
// wire payload; only deviceEventSeq was added). Unused at runtime;
// safe to delete in a follow-up once the cross-team contract diff
// has been confirmed.
//
// Asymmetric with DirectMessageDeliveredConfirmEvent (which carried
// user/device/status). Intentional per cross-platform spec: the
// sender's UI already knows the chat and message; the SEEN
// broadcast just flips one icon from "delivered" to "seen". Do NOT
// add UserID / DeviceID / Status fields to the live wire payload
// in directmessageseen/wire.go either — same spec constraint
// applies post-migration.
type DirectMessageSeenEvent struct {
	ChatID    string `json:"chatId"`
	MessageID string `json:"messageId"`
}

// SeenDispatchInput is the input the SEEN_ACK handler hands to
// DirectMessageSeenDispatcher.Dispatch on first-seen. The dispatcher
// uses these fields to:
//
//   - Resolve the sender's target devices via UserDeviceQueryService.
//     GetOtherUserDeviceIDs(SenderID, ReceiverDeviceID). The
//     ReceiverDeviceID exclusion is a no-op in the normal cross-user
//     case (the receiver's device isn't in the sender's device list)
//     and correctly excludes the originator in the self-message
//     edge case (sender == receiver).
//   - Build the per-device payload that reaches each sender device's
//     UserDevice room via EventDispatcher.
//
// Structurally identical to DeliveredConfirmDispatchInput (same
// substrate migration shape), but minus the ReceiverUserID and
// Status fields — the SEEN wire payload doesn't carry them per the
// cross-platform spec.
type SeenDispatchInput struct {
	// SenderID is the ORIGINAL SENDER's userId. Target of the
	// fanout (every device of this user receives the SEEN
	// broadcast, modulo the ReceiverDeviceID exclusion in the
	// self-message edge case).
	SenderID string

	// ReceiverDeviceID is the device that acked the seen receipt.
	// Used ONLY as the exclusion argument to GetOtherUserDeviceIDs
	// (no-op when receiver and sender are different users; correctly
	// excludes the originator in the self-message edge case). NOT
	// carried in the outbound wire payload (spec asymmetry vs
	// DELIVERED_CONFIRM).
	ReceiverDeviceID string

	// ChatID identifies the conversation; MessageIDs is the batch of
	// first-seen messages being broadcast. ChatID + MessageIDs are the
	// only fields that reach the sender's wire frame (plus the
	// substrate-injected deviceEventSeq). The dispatcher fans out ONE
	// SEEN event carrying the whole list, allocating device_seq once
	// per device (not once per message).
	ChatID     string
	MessageIDs []string
}

// DirectMessageSeenDispatcher fans the first-seen broadcast out to
// the ORIGINAL SENDER's devices via the device-event substrate
// (EventDispatcher → per-device device_seq → Kafka persistence via
// device-event-store → UserDevice room emit). Replaces the legacy
// direct UserPersonal(senderID) broadcast.
//
// Sibling of DirectMessageDeliveredConfirmDispatcher — same shape,
// same substrate plumbing; differs only in the wire payload field
// set (SEEN is minimal: chatId + messageId; DELIVERED_CONFIRM
// carries userId + deviceId + status as well).
//
// Dispatch is best-effort: returns nil for every handled outcome
// (zero target devices, device-resolution failure logged +
// continued, per-device emit failure logged + continued by the
// substrate). The SEEN_ACK handler's flow MUST NOT break on
// broadcast failure — the receiver's ack is processed; the
// sender-side UI flip is a companion-effect best-effort.
type DirectMessageSeenDispatcher interface {
	Dispatch(ctx context.Context, in SeenDispatchInput) error
}

// DirectMessageSeenAckValidator is the application-side abstraction
// over the inbound-DTO validation pipeline. Returns nil if the
// payload is valid, or a non-nil error composing every per-field
// violation via errors.Join.
//
// The returned error is for INTERNAL use only — observability /
// logs / metrics. Callers MUST NOT forward it to the wire; the
// client receives only the categorical BAD_REQUEST via
// SocketErrorResponder. Same security boundary as every other
// validator in this codebase.
type DirectMessageSeenAckValidator interface {
	Validate(p DirectChatSeenAckPayload) error
}
