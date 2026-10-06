package directmessage

import (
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
// deviceEventSeq (the per-device sequence; for DIRECT_MESSAGE_SEND it
// is assigned by the DeviceEventStore AppendBatch call); all 11
// pre-existing fields and their JSON tags are unchanged so the wire
// contract is preserved.

// DeliveryDispatchInput is the receiver-side input — everything
// needed to build per-device payloads, decoupled from the inbound
// DTO (directmessagedelivery.Targets consumes it). It does NOT carry
// validation-only fields (e.g., the upstream MessageID from
// DirectChatMessagePayload — that becomes the sender's
// clientMessageId in the ack; the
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
	// The FULL slice — receiver envelopes AND sender-companion
	// envelopes interleaved. directmessagedelivery.Targets keeps only
	// IsSenderCompanion == false entries; directmessagesendersync
	// handles the inverse.
	Envelopes []MessageEnvelope
}
