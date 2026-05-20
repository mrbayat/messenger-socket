package directmessage

import (
	"context"

	"socket-gateway-service/internal/domain/chat"
)

// SenderDeviceSyncInput carries everything a future implementation
// will need to fan a "your message" sync event out to the sender's
// OTHER devices — i.e., every device the same user has connected
// except the one that originated the request. Multi-device-aware
// messengers (WhatsApp, Signal, iMessage) rely on this so a send
// from mobile shows up instantly on desktop / web / tablet.
//
// Field shape mirrors DeliveryDispatchInput (receiver-side) with two
// sender-sync-specific additions:
//
//   - SenderUserID: whose other devices we're syncing to. The sender,
//     by definition. Kept explicit so the field is reachable without
//     re-deriving it from the auth session inside the dispatcher.
//
//   - OriginatingDeviceID: which device to EXCLUDE from the fan-out
//     (it already has the message — it sent the request). Populated
//     from the authenticated socket session (the device that
//     submitted DIRECT_MESSAGE_SEND). The dispatcher's loop skips
//     any envelope whose DeviceID matches this value.
type SenderDeviceSyncInput struct {
	MessageID        string
	MessageType      chat.MessageType
	ReplyToMessageID string
	IsForward        bool
	ChatID           string
	// Bucket mirrors envelope.Data.Bucket — passed through verbatim
	// so sender-companion devices see the same authoritative bucket
	// the receiver-side dispatcher will emit.
	Bucket         int64
	Timestamp      int64
	ReceiverUserID string
	SenderUserID   string

	// OriginatingDeviceID identifies the device that submitted the
	// DIRECT_MESSAGE_SEND request. The future implementation MUST
	// exclude this device from the fan-out — it already has the
	// message; sending to it would be a duplicate. Empty string is
	// passed today (no auth session yet); the future implementation
	// will be reached only after auth lands.
	OriginatingDeviceID string

	// Envelopes are the per-device ciphertexts from the inbound DTO.
	// SAME slice as DeliveryDispatchInput.Envelopes — the dispatcher
	// receives the FULL slice (receiver + sender-companion envelopes
	// interleaved) and filters internally on IsSenderCompanion. The
	// sender-companion dispatcher iterates only IsSenderCompanion ==
	// true envelopes; the receiver dispatcher does the inverse. Both
	// seeing the full slice and filtering in their own loops is
	// zero-allocation routing on the hot path.
	Envelopes []MessageEnvelope
}

// SenderDeviceSyncDispatcher fans the just-sent message out to the
// sender's OTHER devices. Symmetric in naming and signature with
// DirectMessageDeliveryDispatcher; the two are kept as separate
// types because they serve different concerns (sender devices vs.
// receiver devices) and conflating them onto one interface would
// bloat its surface and obscure intent.
//
// CURRENT PHASE: placeholder. Dispatch is a no-op with a TODO
// describing the eventual flow. The structural contract — input
// shape, integration point in the handler flow, DI registration —
// is finalized here so the future implementation phase is purely
// additive (fill the body, add struct dependencies, register them
// in DI; nothing the handler or DTOs care about changes).
//
// Return type matches the receiver dispatcher: error today, always
// nil. The future implementation may keep it best-effort (nil even
// on per-device failure) or surface unexpected errors that
// WithErrorRecovery should translate into INTERNAL_SERVER_ERROR.
// Keeping the error in the signature now means that decision is the
// future implementation's to make, not a breaking API change.
type SenderDeviceSyncDispatcher interface {
	Dispatch(ctx context.Context, in SenderDeviceSyncInput) error
}
