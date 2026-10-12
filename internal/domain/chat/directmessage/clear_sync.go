package directmessage

// Per-device ciphertext count bounds for one
// DIRECT_MESSAGE_CLEAR_SYNC request. An empty messages list is valid:
// the user has no companion device to sync, so the chat state is still
// deleted but nothing is persisted or emitted.
const (
	MinClearSyncCiphertextsPerEvent = 0
	MaxClearSyncCiphertextsPerEvent = 2
)

// DirectMessageClearSyncDeviceCiphertext is one per-device ciphertext
// in the DIRECT_MESSAGE_CLEAR_SYNC payload.
//
// The companion devices learn which chat to clear by decrypting the
// ciphertext; the outbound DIRECT_MESSAGE_CLEAR_SYNC event carries no
// chatId.
type DirectMessageClearSyncDeviceCiphertext struct {
	DeviceID   string `json:"deviceId"`
	Ciphertext string `json:"ciphertext"`
}

// DirectMessageClearSyncPayload is the INBOUND DTO. ChatID is
// required: the gateway deletes the user's chat state for it in
// message-state-service before anything else. Messages may be empty.
type DirectMessageClearSyncPayload struct {
	ChatID   string                                   `json:"chatId"`
	Messages []DirectMessageClearSyncDeviceCiphertext `json:"messages"`
}

// MIGRATION NOTE: the legacy DirectMessageClearedEvent type
// (previously the fanout payload on the legacy "message" Socket.IO
// channel) has been removed. The clear-sync fanout is persisted
// through DeviceEventStore AppendBatch (directmessageclearpersist,
// store event_type DIRECT_MESSAGE_CLEARED) and emitted with the
// store-assigned seqs under the wire event DIRECT_MESSAGE_CLEAR_SYNC;
// the per-device payload type is deviceevent.DirectMessageClearedPayload.
//
// What stays here: the inbound DTO + validator + persist input + ACK
// payload. The handler still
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

// ClearSyncDispatchInput is what the handler hands to the
// directmessageclearpersist orchestrator. Mirrors the delete-for-me
// sibling's input shape but narrower (no ChatID — the persisted and
// emitted events carry no chatId).
//
// UserID owns every persisted row (companion-only fanout).
// OriginatingDeviceID is the device that submitted the request (the
// authenticated socket session's deviceId); any entry whose DeviceID
// matches it is skipped — the originating device already applied the
// clear locally — and it populates the payload's SenderDeviceID.
type ClearSyncDispatchInput struct {
	UserID              string
	OriginatingDeviceID string
	Ciphertexts         []DirectMessageClearSyncDeviceCiphertext
}
