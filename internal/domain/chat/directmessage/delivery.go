package directmessage

import (
	"context"

	"socket-gateway-service/internal/domain/chat"
)

// MIGRATION NOTE (substrate phase 8 — DIRECT_MESSAGE_SEND):
// The legacy DirectMessageDeliveredEvent struct that used to live
// here (previously the wire shape for both DIRECT_MESSAGE_DELIVERED
// and DIRECT_MESSAGE_SYNC) has been REMOVED. The wire shape now
// lives in the application layer alongside the dispatchers that
// produce it, as DirectMessageDeliveredWirePayload in
// internal/application/service/directmessagedelivery/wire.go (which
// the sender-companion transformer in
// internal/application/service/directmessagesendersync/wire.go also
// imports — one struct, two transformers). The new struct adds
// deviceEventSeq (the per-device monotonic sequence the substrate
// allocates via Redis INCR); all 11 pre-existing fields and their
// JSON tags are unchanged so the wire contract is preserved.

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
	Timestamp        int64
	ReceiverUserID   string
	SenderUserID     string
	// DisplayName is the sender's display name, sourced from the
	// authenticated socket session (session.DisplayName). The
	// dispatcher carries it onto the per-device wire payload so each
	// receiver device learns the sender's display name alongside the
	// message. Always sourced from the session — never from the
	// inbound payload.
	DisplayName string
	// SenderDeviceID identifies WHICH of the sender's devices
	// produced the message. Populated by the handler from
	// session.DeviceID (the authenticated socket session). The
	// dispatcher writes it onto the wire payload's SenderDeviceID
	// field on the base struct, ONCE before the per-device loop —
	// every per-device struct-copy inherits it for free.
	//
	// In the sender-companion dispatcher the same value lives under
	// SenderDeviceSyncInput.OriginatingDeviceID (which names the
	// value's *role* in that dispatcher: the device to exclude from
	// the companion loop). Both fields hold the same string from
	// session.DeviceID — kept under separate names because each
	// names the value's local meaning, not a duplication.
	SenderDeviceID string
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
