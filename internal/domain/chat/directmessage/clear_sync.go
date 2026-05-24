package directmessage

import "context"

// Per-device ciphertext count bounds for one
// DIRECT_MESSAGE_CLEAR_SYNC request. Mirrors
// MaxDeleteForMeMessagesPerEvent (the project-wide companion-fanout
// cap of 6 — one ciphertext per companion device). Keeping the cap
// uniform across the companion-fanout events means a future config
// promotion of the device cap covers them together.
const (
	MinClearSyncCiphertextsPerEvent = 1
	MaxClearSyncCiphertextsPerEvent = 6
)

// DirectMessageClearSyncDeviceCiphertext is one per-device ciphertext
// in the DIRECT_MESSAGE_CLEAR_SYNC payload. The payload itself is a
// flat TOP-LEVEL JSON ARRAY of these items — there is no wrapping
// object and no chatId at the wire level.
//
// The chat being cleared is encoded INSIDE the ciphertext (which the
// client decrypts to learn which chat to clear). The gateway routes
// the ciphertexts and does not need to know which chat is affected.
type DirectMessageClearSyncDeviceCiphertext struct {
	DeviceID   string `json:"deviceId"`
	Ciphertext string `json:"ciphertext"`
}

// DirectMessageClearSyncPayload is the INBOUND DTO — a named alias
// for the top-level JSON array. Naming it explicitly (vs. inlining
// []DirectMessageClearSyncDeviceCiphertext) keeps the validator and
// dispatcher signatures self-documenting and matches the project's
// other DTO conventions.
//
// Go's encoding/json handles top-level arrays natively when the
// target is a slice type — `json.Unmarshal(raw, &payload)` works on
// this alias the same as on a struct.
type DirectMessageClearSyncPayload []DirectMessageClearSyncDeviceCiphertext

// MIGRATION NOTE: the legacy DirectMessageClearedEvent type
// (previously the fanout payload on the legacy "message" Socket.IO
// channel) has been removed. The clear-sync fanout now flows
// through the Phase 1 device-event substrate
// (eventdispatcher.Service) on the "device:event" channel; the
// per-device payload type is deviceevent.DirectMessageClearedPayload. See
// docs/device-events.md for the substrate architecture.
//
// What stays here: the inbound DTO + validator + dispatcher
// interface + dispatch input + ACK payload. The handler still
// emits the ACK on the legacy "message" channel because ACKs are
// ephemeral protocol confirmations, not persistent client state
// transitions — only the latter belong on the substrate.

// DirectMessageClearSyncAckPayload is the ACK payload sent back to
// the originating socket. EMPTY by spec — marshals to {} via the
// zero-field struct. A named type (vs. inline `struct{}{}`) documents
// the intent and gives a stable spot to add fields if the contract
// ever evolves.
type DirectMessageClearSyncAckPayload struct{}

// DirectMessageClearSyncValidator is the application-side validation
// contract. Mirrors the other per-event validators: pure function
// (no context, no I/O), errors.Join-composed multi-violation,
// returned error is observability-only — the wire response is the
// categorical BAD_REQUEST via SocketErrorResponder.
type DirectMessageClearSyncValidator interface {
	Validate(p DirectMessageClearSyncPayload) error
}

// ClearSyncDispatchInput is what the handler hands to the dispatcher.
// Mirrors the delete-for-me sibling's input shape but narrower (no
// ChatID — the clear-chat event has no chatId anywhere).
//
// OriginatingDeviceID is the device that submitted the request (the
// authenticated socket session's deviceId). The dispatcher MUST skip
// any entry whose DeviceID matches this value — the originating
// device already applied the clear locally.
type ClearSyncDispatchInput struct {
	UserID              string
	OriginatingDeviceID string
	Ciphertexts         []DirectMessageClearSyncDeviceCiphertext
}

// DirectMessageClearSyncDispatcher fans the per-device ciphertexts
// out to the authenticated user's companion devices. One emit per
// device; per-device payload via struct-copy-then-mutate;
// originating device excluded; per-device failure isolation.
//
// Sibling of DirectMessageDeleteForMeSyncDispatcher — same fan-out
// mechanics, narrower payload (just ciphertext).
//
// CURRENT PHASE: realtime-only. Offline-device persistence is a
// future phase (see TODO markers in the dispatcher implementation).
type DirectMessageClearSyncDispatcher interface {
	Dispatch(ctx context.Context, in ClearSyncDispatchInput) error
}
