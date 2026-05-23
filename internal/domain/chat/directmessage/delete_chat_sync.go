package directmessage

import "context"

// Per-device ciphertext count bounds for one
// DIRECT_MESSAGE_DELETE_CHAT_SYNC request. Matches the project-wide
// companion-fanout cap of 6 (one ciphertext per companion device),
// kept uniform across the sibling sync events so a future config
// promotion covers them together.
const (
	MinDeleteChatSyncCiphertextsPerEvent = 1
	MaxDeleteChatSyncCiphertextsPerEvent = 6
)

// DirectMessageDeleteChatSyncDeviceCiphertext is one per-device
// ciphertext in the DIRECT_MESSAGE_DELETE_CHAT_SYNC payload. The
// payload itself is a flat TOP-LEVEL JSON ARRAY of these items —
// there is no wrapping object and no chatId at the wire level.
//
// The chat being deleted is encoded INSIDE the ciphertext (which the
// client decrypts to learn which chat to remove). The gateway routes
// the ciphertexts and does not need to know which chat is affected.
type DirectMessageDeleteChatSyncDeviceCiphertext struct {
	DeviceID   string `json:"deviceId"`
	Ciphertext string `json:"ciphertext"`
}

// DirectMessageDeleteChatSyncPayload is the INBOUND DTO — a named
// alias for the top-level JSON array. Go's encoding/json handles
// top-level arrays natively when the target is a slice type.
type DirectMessageDeleteChatSyncPayload []DirectMessageDeleteChatSyncDeviceCiphertext

// DirectMessageChatDeletedEvent is the OUTBOUND per-device fanout
// payload. Two fields by spec:
//
//   - Ciphertext (per-device): the device-specific tombstone the
//     client decrypts to apply the chat-delete locally.
//   - SenderDeviceID: identifies WHICH of the user's devices
//     originated the delete. Populated server-side from
//     session.DeviceID at the dispatcher (read from
//     in.OriginatingDeviceID — same value, named for its role in
//     the exclusion loop). Never sourced from the inbound payload.
//
// No chatId — the chat being deleted is encoded in the ciphertext.
// Sibling shape to DirectMessageClearedEvent.
type DirectMessageChatDeletedEvent struct {
	Ciphertext     string `json:"ciphertext"`
	SenderDeviceID string `json:"senderDeviceId"`
}

// DirectMessageDeleteChatSyncAckPayload is the ACK payload sent back
// to the originating socket. EMPTY by spec — marshals to {} via the
// zero-field struct, same as the clear-sync ACK.
type DirectMessageDeleteChatSyncAckPayload struct{}

// DirectMessageDeleteChatSyncValidator is the application-side
// validation contract. Mirrors the sibling per-event validators:
// pure function (no context, no I/O), errors.Join-composed
// multi-violation, returned error is observability-only — the wire
// response is the categorical BAD_REQUEST via SocketErrorResponder.
type DirectMessageDeleteChatSyncValidator interface {
	Validate(p DirectMessageDeleteChatSyncPayload) error
}

// DeleteChatSyncDispatchInput is what the handler hands to the
// dispatcher. Mirrors the clear-sync sibling's input shape exactly
// (UserID + OriginatingDeviceID + Ciphertexts) — chat-level
// companion-fanout events have no chatId at any layer.
//
// OriginatingDeviceID has two roles inside the dispatcher:
//
//   - Drives the originating-device exclusion in the per-device
//     loop (the submitting device already applied the delete
//     locally; echoing it back would be a duplicate).
//   - Populates the wire payload's SenderDeviceID field on base
//     (named for its meaning on the wire vs. its role here).
//
// Same dual-purpose pattern as the just-completed senderDeviceId
// refactor across the sibling sync events.
type DeleteChatSyncDispatchInput struct {
	UserID              string
	OriginatingDeviceID string
	Ciphertexts         []DirectMessageDeleteChatSyncDeviceCiphertext
}

// DirectMessageDeleteChatSyncDispatcher fans the per-device
// ciphertexts out to the authenticated user's companion devices.
// One emit per device; per-device payload via struct-copy-then-
// mutate; originating device excluded; per-device failure isolation.
//
// Sibling of DirectMessageClearSyncDispatcher — same fan-out
// mechanics, different event name and payload struct.
//
// CURRENT PHASE: realtime-only. Offline-device persistence is a
// future phase shared with the sibling sync events (see TODO
// markers in the dispatcher implementation).
type DirectMessageDeleteChatSyncDispatcher interface {
	Dispatch(ctx context.Context, in DeleteChatSyncDispatchInput) error
}
