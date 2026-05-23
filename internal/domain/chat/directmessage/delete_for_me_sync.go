package directmessage

import "context"

// Per-device message-count bounds for one DIRECT_MESSAGE_DELETE_FOR_ME_SYNC
// request. The ceiling mirrors MaxEnvelopesPerMessage (the per-message
// device cap for DIRECT_MESSAGE_SEND): a user's per-device sync ships
// one ciphertext per companion device, and six is the project-wide
// device-cap ceiling. A future phase can promote either constant to
// config; they stay deliberately co-located in spirit (same ceiling,
// different concept) so a change to one prompts the operator to
// consider the other.
const (
	MinDeleteForMeMessagesPerEvent = 1
	MaxDeleteForMeMessagesPerEvent = 6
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
//     (matches the project-wide device cap; see
//     MaxEnvelopesPerMessage).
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

// DirectMessageDeletedForMeEvent is the OUTBOUND per-device fanout
// payload. Exactly two fields by spec — the chat the deletion belongs
// to (so the receiving device's UI knows where to apply it) and the
// device-specific ciphertext (which bundles the actual message-IDs
// inside an opaque blob).
//
// SenderDeviceID identifies WHICH of the user's devices originated
// the delete. Populated server-side from session.DeviceID at the
// dispatcher (read from in.OriginatingDeviceID — same value, named
// for its role in the exclusion loop). Never sourced from the
// inbound payload. Consistent with the same field on
// DirectMessageDeliveredEvent, DirectMessageClearedEvent, and
// DirectMessageDeletedForEveryoneEvent.
type DirectMessageDeletedForMeEvent struct {
	ChatID         string `json:"chatId"`
	Ciphertext     string `json:"ciphertext"`
	SenderDeviceID string `json:"senderDeviceId"`
}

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
// dispatcher. Mirrors the shape SenderDeviceSyncInput uses but
// narrower — the delete-for-me fanout carries no message metadata
// (no MessageID, no MessageType, no Bucket, no Timestamp), only the
// chatId and per-device ciphertexts.
//
// OriginatingDeviceID is the device that submitted the sync request
// (the authenticated socket session's deviceId). The dispatcher MUST
// skip any Messages[i] whose DeviceID matches this value — the
// originating device already has the deletion locally; echoing it
// back would be a redundant emit.
type DeleteForMeSyncDispatchInput struct {
	UserID              string
	OriginatingDeviceID string
	ChatID              string
	Messages            []DirectMessageDeleteForMeMessage
}

// DirectMessageDeleteForMeSyncDispatcher fans the per-device tombstone
// ciphertexts out to the authenticated user's companion devices. One
// emit per device (per-device payload via struct-copy-then-mutate);
// originating device excluded; per-device failure isolation.
//
// Structurally a SIBLING of SenderDeviceSyncDispatcher: same fan-out
// shape, narrower payload. Two distinct interfaces because the two
// dispatchers carry different inputs and serve different concerns —
// conflating them would bloat the surface and obscure intent.
//
// CURRENT PHASE: realtime-only. Offline-device persistence is a
// future phase (see the TODO markers in the dispatcher
// implementation).
type DirectMessageDeleteForMeSyncDispatcher interface {
	Dispatch(ctx context.Context, in DeleteForMeSyncDispatchInput) error
}
