package directmessage

// Per-device message-count bounds for one DIRECT_MESSAGE_DELETE_FOR_ME_SYNC
// request.
const (
	MinDeleteForMeMessagesPerEvent = 1
	MaxDeleteForMeMessagesPerEvent = 2
)

// DirectMessageDeleteForMeMessage is one per-device tombstone payload.
// The "messages" naming follows the cross-platform spec — each entry is
// one device-targeted ciphertext that bundles whatever set of deleted
// message-IDs the originating client encrypted for that device. The
// ciphertext is opaque to the gateway (routing, never decryption).
type DirectMessageDeleteForMeMessage struct {
	DeviceID   string `json:"deviceId"`
	Ciphertext string `json:"ciphertext"`
}

// DirectMessageDeleteForMeSyncPayload is the INBOUND DTO for the
// DIRECT_MESSAGE_DELETE_FOR_ME_SYNC event. The originating device
// supplies per-device-encrypted tombstones for the user's companion
// devices; the gateway routes each Ciphertext to its DeviceID's
// UserDevice room (excluding the originating device).
//
// CONTRACT NOTES:
//
//   - The list is constrained to MaxDeleteForMeMessagesPerEvent items
//     (currently 2).
//   - Each DeviceID is assumed to belong to the AUTHENTICATED user's
//     own devices (companion devices). The fanout uses
//     room.UserDevice(authUserID, claimedDeviceID); a foreign DeviceID
//     just addresses a room nobody is in (harmless waste, naturally
//     scoped by the authenticated user's room namespace). No
//     server-side cross-check against the user's device list is
//     performed here — the cryptographic layer is the source of truth
//     (a foreign device cannot decrypt anyway).
type DirectMessageDeleteForMeSyncPayload struct {
	ChatID   string                            `json:"chatId"`
	Messages []DirectMessageDeleteForMeMessage `json:"messages"`
}

// MIGRATION NOTE: the legacy DirectMessageDeletedForMeEvent type
// (previously the fanout payload built by this flow's dispatcher
// and emitted via response.Success) has been removed. The
// delete-for-me tombstones are now persisted through DeviceEventStore
// AppendBatch (directmessagedeleteformepersist) and emitted on the
// project-standard "message" channel; the public wire payload type
// is directmessagedeleteformesync.DirectMessageDeletedForMeWirePayload
// (per-event, co-located with the fanout).
//
// What stays here: the inbound DTO + per-message item type +
// validator interface + dispatch input + ACK payload + count
// constants. The ACK is not persisted: it is an ephemeral protocol
// confirmation, not a persistent client state transition.
//
// Wire event name + existing wire fields (chatId + ciphertext +
// senderDeviceId) are UNCHANGED from the pre-migration contract;
// the migration adds a deviceEventSeq field via the transformer.

// DirectMessageDeleteForMeSyncAckPayload is the ACK payload sent back
// to the originating socket. Minimal by spec: just the chatId, so the
// originating client can correlate the ack with its in-flight delete
// request.
type DirectMessageDeleteForMeSyncAckPayload struct {
	ChatID string `json:"chatId"`
}

// DirectMessageDeleteForMeSyncValidator is the application-side
// validation contract for DIRECT_MESSAGE_DELETE_FOR_ME_SYNC. Mirrors
// the other per-event validator interfaces in this package: pure
// function (no context, no I/O), errors.Join-composed multi-violation,
// returned error is observability-only — the wire response is the
// categorical BAD_REQUEST via SocketErrorResponder.
type DirectMessageDeleteForMeSyncValidator interface {
	Validate(p DirectMessageDeleteForMeSyncPayload) error
}

// DeleteForMeSyncDispatchInput is what the handler hands to the
// persist orchestrator (directmessagedeleteformesync.Targets builds
// the per-device rows from it). Narrower than SenderDeviceSyncInput —
// the delete-for-me fanout carries no message metadata (no MessageID,
// no MessageType, no Timestamp), only the chatId and per-device
// ciphertexts. UserID (the authenticated user) owns every row.
//
// OriginatingDeviceID is the device that submitted the sync request
// (the authenticated socket session's deviceId). Any Messages[i] whose
// DeviceID matches this value is skipped — the originating device
// already has the deletion locally.
type DeleteForMeSyncDispatchInput struct {
	UserID              string
	OriginatingDeviceID string
	ChatID              string
	Messages            []DirectMessageDeleteForMeMessage
}
