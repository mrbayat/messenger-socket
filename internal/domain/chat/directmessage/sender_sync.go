package directmessage

import (
	"context"

	"github.com/matfa/api-gateway-websocket/internal/domain/chat"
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
//     (it already has the message — it sent the request). Empty
//     string today because the auth session that produces device IDs
//     isn't wired yet. The future implementation will rely on auth
//     being in place before this dispatcher is filled in.
//
// Devices is the SAME slice the receiver fan-out uses. In E2EE
// messengers the sender's own devices need their own ciphertexts too,
// typically delivered as additional entries in the per-device list.
// The future implementation will partition Devices by which user each
// entry belongs to. This phase doesn't have to solve the schema
// question.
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
	// DIRECT_MESSAGE_SEND request. The future implementation MUST
	// exclude this device from the fan-out — it already has the
	// message; sending to it would be a duplicate. Empty string is
	// passed today (no auth session yet); the future implementation
	// will be reached only after auth lands.
	OriginatingDeviceID string

	// Devices are the per-device ciphertexts from the inbound DTO.
	// Same slice as DeliveryDispatchInput.Devices. The future
	// implementation matches each sender device against an entry in
	// this slice; whether sender entries are addressed via a
	// dedicated field on the DTO or interleaved with receiver entries
	// is a schema decision deferred to that phase.
	//
	// TODO(e2ee): the inbound DTO currently models receiver-only
	// device ciphertexts. The future sender-sync implementation
	// needs either (a) a DTO schema extension that distinguishes
	// recipient-user per device entry, or (b) a server-side
	// re-encryption pattern. Out of scope this phase.
	Devices []DeviceCiphertext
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
