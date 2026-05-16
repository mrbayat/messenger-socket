package directmessage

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
type DirectChatSeenAckPayload struct {
	ChatID    string `json:"chatId"`
	SenderID  string `json:"senderId"`
	Bucket    int64  `json:"bucket"`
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
type DirectMessageSeenAckEcho struct {
	ChatID    string `json:"chatId"`
	MessageID string `json:"messageId"`
}

// DirectMessageSeenEvent is the SEEN broadcast payload — MINIMAL by
// design. Two fields only: chatId + messageId.
//
// Asymmetric with DirectMessageDeliveredConfirmEvent (which carries
// user/device/bucket/status). Intentional per cross-platform spec:
// the sender's UI already knows the chat and message; the SEEN
// broadcast just flips one icon from "delivered" to "seen". Adding
// extra fields would be wasted bandwidth on every read-receipt.
//
// Do NOT add UserID, DeviceID, Bucket, or Status fields. If product
// wants per-device or per-user analytics on the sender side, that's
// a separate event name (e.g., DIRECT_MESSAGE_SEEN_DETAILED), NOT
// an overload of this contract.
type DirectMessageSeenEvent struct {
	ChatID    string `json:"chatId"`
	MessageID string `json:"messageId"`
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
