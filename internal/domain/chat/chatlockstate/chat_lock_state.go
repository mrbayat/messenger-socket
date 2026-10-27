// Package chatlockstate holds the domain types for the
// chat:lock:state event family — syncing encrypted chat-lock
// state across the originating user's companion devices.
//
// Structural twin of internal/domain/chat/chatfolder: top-level
// array DTO (no wrapping object), per-device ciphertext bounds
// 1-2, companion-only fanout with originating-device exclusion.
// Rows persist through DeviceEventStore AppendBatch
// (chatlockstatesyncpersist) and emit as chat:lock:state:sync
// with store-assigned seqs. Inbound is mobile-only.
//
// Pure Go — no infrastructure imports.
package chatlockstate

// Per-device ciphertext count bounds for one chat:lock:state
// request. Caps at 2 companion ciphertexts per request.
const (
	MinChatLockStateCiphertextsPerEvent = 1
	MaxChatLockStateCiphertextsPerEvent = 2
)

// ChatLockStateDeviceCiphertext is one per-device ciphertext in
// the chat:lock:state payload. The payload itself is a flat
// TOP-LEVEL JSON ARRAY of these items — there is no wrapping
// object.
//
// The lock-state snapshot is encoded INSIDE the ciphertext (which
// the client decrypts). The gateway routes the ciphertexts and
// does not decrypt.
type ChatLockStateDeviceCiphertext struct {
	DeviceID   string `json:"deviceId"`
	Ciphertext string `json:"ciphertext"`
}

// ChatLockStatePayload is the INBOUND DTO — a named alias for
// the top-level JSON array. Naming it explicitly keeps the
// validator and dispatcher signatures self-documenting and
// matches the chatfolder sibling.
type ChatLockStatePayload []ChatLockStateDeviceCiphertext

// ChatLockStateAckPayload is the ACK payload sent back to the
// originating socket. EMPTY by spec — marshals to {}. A named
// type documents the intent and mirrors
// chatfolder.ChatFolderSyncAckPayload.
type ChatLockStateAckPayload struct{}

// ChatLockStateDispatchInput is what the handler hands to the
// chatlockstatesyncpersist orchestrator.
//
// UserID owns every persisted row (companion-only fanout).
// OriginatingDeviceID is the device that submitted the request;
// any entry whose DeviceID matches it is skipped, and it
// populates the payload's SenderDeviceID.
type ChatLockStateDispatchInput struct {
	UserID              string
	OriginatingDeviceID string
	Ciphertexts         []ChatLockStateDeviceCiphertext
}
