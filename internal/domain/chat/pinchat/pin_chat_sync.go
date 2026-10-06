// Package pinchat holds the domain types for the PIN_CHAT_SYNC
// event family — pinning a chat across the originating user's
// companion devices.
//
// Structural twin of internal/domain/chat/directmessage/clear_sync.go:
// top-level array DTO (no wrapping object, no chatId at the wire
// level — the chat is encoded inside each device's ciphertext),
// per-device ciphertext bounds 1-2, companion-only fanout with
// originating-device exclusion. The rows are persisted through
// DeviceEventStore AppendBatch (pinchatsyncpersist) and emitted with
// the store-assigned seqs via the wire transformer.
//
// Pure Go — no infrastructure imports.
package pinchat

// Per-device ciphertext count bounds for one PIN_CHAT_SYNC
// request. Mirrors archivechat.MinArchiveChatSyncCiphertextsPerEvent /
// MaxArchiveChatSyncCiphertextsPerEvent. Pin chat sync caps at 2
// companion ciphertexts per request.
const (
	MinPinChatSyncCiphertextsPerEvent = 1
	MaxPinChatSyncCiphertextsPerEvent = 2
)

// PinChatSyncDeviceCiphertext is one per-device ciphertext in the
// PIN_CHAT_SYNC payload. The payload itself is a flat TOP-LEVEL
// JSON ARRAY of these items — there is no wrapping object and no
// chatId at the wire level.
//
// The chat being pinned is encoded INSIDE the ciphertext (which the
// client decrypts to learn which chat to pin). The gateway routes
// the ciphertexts and does not need to know which chat is affected.
type PinChatSyncDeviceCiphertext struct {
	DeviceID   string `json:"deviceId"`
	Ciphertext string `json:"ciphertext"`
}

// PinChatSyncPayload is the INBOUND DTO — a named alias for the
// top-level JSON array. Naming it explicitly (vs. inlining
// []PinChatSyncDeviceCiphertext) keeps the validator and dispatcher
// signatures self-documenting and matches the clear-sync sibling.
//
// Go's encoding/json handles top-level arrays natively when the
// target is a slice type — `json.Unmarshal(raw, &payload)` works
// on this alias the same as on a struct.
type PinChatSyncPayload []PinChatSyncDeviceCiphertext

// PinChatSyncAckPayload is the ACK payload sent back to the
// originating socket. EMPTY by spec — marshals to {} via the
// zero-field struct. A named type (vs. inline `struct{}{}`)
// documents the intent and gives a stable spot to add fields if
// the contract ever evolves. Mirrors
// directmessage.DirectMessageClearSyncAckPayload exactly.
type PinChatSyncAckPayload struct{}

// PinChatSyncValidator is the application-side validation
// contract. Pure function (no context, no I/O), errors.Join-
// composed multi-violation, returned error is observability-only
// — the wire response is the categorical BAD_REQUEST via
// SocketErrorResponder.
type PinChatSyncValidator interface {
	Validate(p PinChatSyncPayload) error
}

// PinChatSyncDispatchInput is what the handler hands to the
// pinchatsyncpersist orchestrator.
//
// UserID owns every persisted row (companion-only fanout).
// OriginatingDeviceID is the device that submitted the request (the
// authenticated socket session's deviceId); any entry whose DeviceID
// matches it is skipped — the originating device already applied the
// pin locally — and it populates the payload's SenderDeviceID.
type PinChatSyncDispatchInput struct {
	UserID              string
	OriginatingDeviceID string
	Ciphertexts         []PinChatSyncDeviceCiphertext
}
