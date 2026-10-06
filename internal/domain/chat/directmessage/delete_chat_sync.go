package directmessage

// Per-device ciphertext count bounds for one
// DIRECT_MESSAGE_DELETE_CHAT_SYNC request.
const (
	MinDeleteChatSyncCiphertextsPerEvent = 1
	MaxDeleteChatSyncCiphertextsPerEvent = 2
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

// MIGRATION NOTE: the legacy DirectMessageChatDeletedEvent type
// (previously the fanout payload built by this flow's dispatcher
// and emitted via response.Success) has been removed. The chat-
// delete-sync fanout is persisted through DeviceEventStore AppendBatch
// (directmessagedeletechatpersist) and emitted with the store-assigned
// seqs on the project-standard "message" channel; the public wire
// payload type is
// directmessagedeletechatsync.DirectMessageChatDeletedWirePayload
// (per-event, co-located with the emitter).
//
// What stays here: the inbound DTO + validator + persist input + ACK
// payload. The handler still
// emits the ACK on the legacy "message" channel because ACKs are
// ephemeral protocol confirmations, not persistent client state
// transitions — only the latter belong on the substrate's
// device_seq-allocated path.
//
// Wire event name + existing wire fields (ciphertext +
// senderDeviceId) are UNCHANGED from the pre-migration contract;
// the migration adds a deviceEventSeq field via the transformer.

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
// directmessagedeletechatpersist orchestrator. Same shape as the
// clear-sync sibling's input (UserID + OriginatingDeviceID +
// Ciphertexts) — chat-level companion-fanout events have no chatId at
// any layer.
//
// UserID owns every persisted row (companion-only fanout).
// OriginatingDeviceID has two roles:
//
//   - Drives the originating-device exclusion (the submitting device
//     already applied the delete locally; echoing it back would be a
//     duplicate).
//   - Populates the payload's SenderDeviceID field.
type DeleteChatSyncDispatchInput struct {
	UserID              string
	OriginatingDeviceID string
	Ciphertexts         []DirectMessageDeleteChatSyncDeviceCiphertext
}
