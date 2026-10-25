// Package chatfolder holds the domain types for the
// chat:folder:sync event family — syncing encrypted chat-folder
// state across the originating user's companion devices.
//
// Structural twin of internal/domain/chat/pinchat/pin_chat_sync.go:
// top-level array DTO (no wrapping object, no chatId at the wire
// level — the chat is encoded inside each device's ciphertext),
// per-device ciphertext bounds 1-2, companion-only fanout with
// originating-device exclusion. The rows are persisted through
// DeviceEventStore AppendBatch (chatfoldersyncpersist) and emitted
// with the store-assigned seqs via the wire transformer.
//
// Pure Go — no infrastructure imports.
package chatfolder

// Per-device ciphertext count bounds for one chat:folder:sync
// request. Mirrors pinchat.MinPinChatSyncCiphertextsPerEvent /
// MaxPinChatSyncCiphertextsPerEvent. Chat-folder sync caps at 2
// companion ciphertexts per request.
const (
	MinChatFolderSyncCiphertextsPerEvent = 1
	MaxChatFolderSyncCiphertextsPerEvent = 2
)

// ChatFolderSyncDeviceCiphertext is one per-device ciphertext in
// the chat:folder:sync payload. The payload itself is a flat
// TOP-LEVEL JSON ARRAY of these items — there is no wrapping
// object and no chatId at the wire level.
//
// The folder snapshot is encoded INSIDE the ciphertext (which
// the client decrypts to learn which folders/chats to apply). The
// gateway routes the ciphertexts and does not need to know which
// folders are affected.
type ChatFolderSyncDeviceCiphertext struct {
	DeviceID   string `json:"deviceId"`
	Ciphertext string `json:"ciphertext"`
}

// ChatFolderSyncPayload is the INBOUND DTO — a named alias for
// the top-level JSON array. Naming it explicitly (vs. inlining
// []ChatFolderSyncDeviceCiphertext) keeps the validator and
// dispatcher signatures self-documenting and matches the pin-chat
// sibling.
//
// Go's encoding/json handles top-level arrays natively when the
// target is a slice type — `json.Unmarshal(raw, &payload)` works
// on this alias the same as on a struct.
type ChatFolderSyncPayload []ChatFolderSyncDeviceCiphertext

// ChatFolderSyncAckPayload is the ACK payload sent back to the
// originating socket. EMPTY by spec — marshals to {} via the
// zero-field struct. A named type (vs. inline `struct{}{}`)
// documents the intent and gives a stable spot to add fields if
// the contract ever evolves. Mirrors pinchat.PinChatSyncAckPayload
// exactly.
type ChatFolderSyncAckPayload struct{}

// ChatFolderSyncDispatchInput is what the handler hands to the
// chatfoldersyncpersist orchestrator.
//
// UserID owns every persisted row (companion-only fanout).
// OriginatingDeviceID is the device that submitted the request (the
// authenticated socket session's deviceId); any entry whose DeviceID
// matches it is skipped — the originating device already applied the
// snapshot locally — and it populates the payload's SenderDeviceID.
type ChatFolderSyncDispatchInput struct {
	UserID              string
	OriginatingDeviceID string
	Ciphertexts         []ChatFolderSyncDeviceCiphertext
}
