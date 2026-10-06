package directmessage

import (
	"socket-gateway-service/internal/domain/chat"
)

// SenderDeviceSyncInput carries everything needed to fan a "your
// message" DIRECT_MESSAGE_SYNC event out to the sender's OTHER devices
// — every companion device except the one that originated the request
// (directmessagesendersync.Targets consumes it).
//
// Field shape mirrors DeliveryDispatchInput (receiver-side) with
// sender-sync-specific additions:
//
//   - SenderUserID: whose other devices we're syncing to.
//
//   - OriginatingDeviceID: which device to EXCLUDE (it gets the ack
//     instead). Populated from the authenticated socket session.
//
//   - CanSeen: false only when the receiver has blocked the sender.
type SenderDeviceSyncInput struct {
	MessageID        string
	MessageType      chat.MessageType
	ReplyToMessageID string
	IsForward        bool
	ChatID           string
	Timestamp        int64
	ReceiverUserID   string
	SenderUserID     string

	// OriginatingDeviceID identifies the device that submitted the
	// DIRECT_MESSAGE_SEND request; it is excluded from the companion
	// fanout. Empty disables the exclusion.
	OriginatingDeviceID string

	// CanSeen is false only when the receiver has blocked the sender
	// (the message is not delivered). Sent to the sender's other
	// devices; the receiver never gets it.
	CanSeen bool

	// Envelopes are the per-device ciphertexts from the inbound DTO —
	// the FULL slice (receiver + sender-companion envelopes
	// interleaved). directmessagesendersync.Targets keeps only
	// IsSenderCompanion == true entries.
	Envelopes []MessageEnvelope
}
