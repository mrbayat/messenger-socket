// Package archivechat holds the domain types for the
// ARCHIVE_CHAT_SYNC event family — archiving a chat across the
// originating user's companion devices.
//
// Structural twin of internal/domain/chat/pinchat/pin_chat_sync.go:
// top-level array DTO (no wrapping object, no chatId at the wire
// level — the chat is encoded inside each device's ciphertext),
// per-device ciphertext bounds 1-6, companion-only fanout with
// originating-device exclusion, substrate-driven dispatch + wire
// transformer.
//
// Pure Go — no infrastructure imports.
package archivechat

import "context"

// Per-device ciphertext count bounds for one ARCHIVE_CHAT_SYNC
// request. Mirrors pinchat.MinPinChatSyncCiphertextsPerEvent /
// MaxPinChatSyncCiphertextsPerEvent (the project-wide companion-
// fanout cap of 6 — one ciphertext per companion device). Keeping
// the cap uniform across the companion-fanout events means a
// future config promotion of the device cap covers them together.
const (
	MinArchiveChatSyncCiphertextsPerEvent = 1
	MaxArchiveChatSyncCiphertextsPerEvent = 6
)

// ArchiveChatSyncDeviceCiphertext is one per-device ciphertext in
// the ARCHIVE_CHAT_SYNC payload. The payload itself is a flat
// TOP-LEVEL JSON ARRAY of these items — there is no wrapping
// object and no chatId at the wire level.
//
// The chat being archived is encoded INSIDE the ciphertext (which
// the client decrypts to learn which chat to archive). The
// gateway routes the ciphertexts and does not need to know which
// chat is affected.
type ArchiveChatSyncDeviceCiphertext struct {
	DeviceID   string `json:"deviceId"`
	Ciphertext string `json:"ciphertext"`
}

// ArchiveChatSyncPayload is the INBOUND DTO — a named alias for
// the top-level JSON array. Naming it explicitly (vs. inlining
// []ArchiveChatSyncDeviceCiphertext) keeps the validator and
// dispatcher signatures self-documenting and matches the pin-chat
// sibling.
//
// Go's encoding/json handles top-level arrays natively when the
// target is a slice type — `json.Unmarshal(raw, &payload)` works
// on this alias the same as on a struct.
type ArchiveChatSyncPayload []ArchiveChatSyncDeviceCiphertext

// ArchiveChatSyncAckPayload is the ACK payload sent back to the
// originating socket. EMPTY by spec — marshals to {} via the
// zero-field struct. A named type (vs. inline `struct{}{}`)
// documents the intent and gives a stable spot to add fields if
// the contract ever evolves. Mirrors pinchat.PinChatSyncAckPayload
// exactly.
type ArchiveChatSyncAckPayload struct{}

// ArchiveChatSyncValidator is the application-side validation
// contract. Pure function (no context, no I/O), errors.Join-
// composed multi-violation, returned error is observability-only
// — the wire response is the categorical BAD_REQUEST via
// SocketErrorResponder.
type ArchiveChatSyncValidator interface {
	Validate(p ArchiveChatSyncPayload) error
}

// ArchiveChatSyncDispatchInput is what the handler hands to the
// dispatcher.
//
// OriginatingDeviceID is the device that submitted the request
// (the authenticated socket session's deviceId). The dispatcher
// MUST skip any entry whose DeviceID matches this value — the
// originating device already applied the archive locally.
type ArchiveChatSyncDispatchInput struct {
	UserID              string
	OriginatingDeviceID string
	Ciphertexts         []ArchiveChatSyncDeviceCiphertext
}

// ArchiveChatSyncDispatcher fans the per-device ciphertexts out
// to the authenticated user's companion devices. One emit per
// device via the substrate; originating device excluded;
// per-device failure isolation owned by the substrate.
//
// Sibling of PinChatSyncDispatcher — same fanout mechanics,
// different intent (archive vs pin), identical payload shape on
// the wire (deviceEventSeq + senderDeviceId + ciphertext).
type ArchiveChatSyncDispatcher interface {
	Dispatch(ctx context.Context, in ArchiveChatSyncDispatchInput) error
}
