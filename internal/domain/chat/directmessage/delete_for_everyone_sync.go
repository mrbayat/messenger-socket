package directmessage

// Per-message-item count bounds for one
// DIRECT_MESSAGE_DELETE_FOR_EVERYONE_SYNC request.
const (
	MinDeleteForEveryoneMessagesPerEvent = 1
	MaxDeleteForEveryoneMessagesPerEvent = 5
)

// DirectMessageDeleteForEveryoneMessage is one per-device tombstone
// payload. IsSenderCompanion discriminates routing the same way the
// DIRECT_MESSAGE_SEND envelope does:
//
//   - false → this entry targets one of the RECEIVER's devices.
//     Routed to user:room:{receiverId}:device:{deviceId}.
//   - true  → this entry targets one of the SENDER's OWN devices
//     (sender-companion). Routed to
//     user:room:{senderUserId}:device:{deviceId}.
//
// The DeviceID field is direction-NEUTRAL — its semantic meaning
// (receiver-device-id vs. sender-companion-device-id) depends on
// IsSenderCompanion. Same convention as MessageEnvelope.
type DirectMessageDeleteForEveryoneMessage struct {
	DeviceID          string `json:"deviceId"`
	IsSenderCompanion bool   `json:"isSenderCompanion"`
	Ciphertext        string `json:"ciphertext"`
}

// DirectMessageDeleteForEveryoneSyncPayload is the INBOUND DTO for
// the DIRECT_MESSAGE_DELETE_FOR_EVERYONE_SYNC event. The originating
// (sender) device supplies per-device-encrypted tombstones for BOTH
// the receiver's devices AND the sender's own companion devices.
//
// CONTRACT NOTES:
//
//   - ReceiverID is the chat partner (the OTHER user in the direct
//     chat). It is NOT the authenticated user. The dispatcher uses
//     it as the target userId for IsSenderCompanion == false
//     entries.
//   - The list is constrained to MaxDeleteForEveryoneMessagesPerEvent
//     items (currently 5).
//   - The validator does NOT enforce the companion/receiver
//     distribution. Zero receiver entries (rare — receiver has no
//     devices at the moment of delete) or zero companion entries
//     (sender has only one device) are both structurally valid.
//   - The validator does NOT enforce that any entry's DeviceID
//     actually belongs to the claimed user. The cryptographic layer
//     is the source of truth (a foreign device cannot decrypt the
//     ciphertext anyway); a malicious mis-routing just emits to a
//     room nobody is in (harmless waste).
type DirectMessageDeleteForEveryoneSyncPayload struct {
	ChatID     string                                  `json:"chatId"`
	ReceiverID string                                  `json:"receiverId"`
	Messages   []DirectMessageDeleteForEveryoneMessage `json:"messages"`
}

// MIGRATION NOTE: the legacy DirectMessageDeletedForEveryoneEvent
// type (previously the fanout payload built by this flow's
// dispatcher and emitted via response.Success) has been removed.
// The delete-for-everyone tombstones are now persisted through
// DeviceEventStore AppendBatch (directmessagedeleteforeveryonepersist)
// and emitted on the project-standard "message" channel; the public
// wire payload type is
// directmessagedeleteforeveryonesync.DirectMessageDeletedForEveryoneWirePayload
// (per-event, co-located with the fanout).
//
// What stays here: the inbound DTO + per-message item type
// (including IsSenderCompanion for server-side routing-direction
// discrimination) + validator interface + dispatch input + ACK
// payload + count constants. The ACK is not persisted: it is an
// ephemeral protocol confirmation, not a persistent client state
// transition.
//
// Wire event name + existing wire fields (chatId + ciphertext +
// senderId + senderDeviceId) are UNCHANGED from the pre-migration
// contract; the migration adds a deviceEventSeq field via the
// transformer. Both receiver and sender-companion devices receive
// the IDENTICAL wire shape — the routing direction
// (IsSenderCompanion) remains server-side-only.

// DirectMessageDeleteForEveryoneSyncAckPayload is the ACK payload
// sent back to the originating socket. Minimal by spec: just the
// chatId so the originating client can correlate the ack with its
// in-flight delete request.
type DirectMessageDeleteForEveryoneSyncAckPayload struct {
	ChatID string `json:"chatId"`
}

// DirectMessageDeleteForEveryoneSyncValidator is the application-side
// validation contract. Mirrors the other per-event validator
// interfaces in this package: pure function (no context, no I/O),
// errors.Join-composed multi-violation, returned error is
// observability-only — the wire response is the categorical
// BAD_REQUEST via SocketErrorResponder.
type DirectMessageDeleteForEveryoneSyncValidator interface {
	Validate(p DirectMessageDeleteForEveryoneSyncPayload) error
}

// DeleteForEveryoneSyncDispatchInput is what the handler hands to
// the persist orchestrator (directmessagedeleteforeveryonesync.Targets
// builds the per-device rows from it):
//
//   - ReceiverID: owning userId for non-companion (receiver) entries.
//     Comes from the validated inbound payload, NOT from the
//     authenticated session (the session owner is the sender).
//   - SenderUserID: owning userId for sender-companion entries. The
//     authenticated user is by definition the sender.
//
// OriginatingDeviceID is the device that submitted the request (the
// authenticated socket session's deviceId). Companion entries whose
// DeviceID matches this value are skipped, AND ONLY companion entries
// — a bare deviceID check could wrongly drop a receiver device with a
// coincidentally-matching id (deviceIDs are per-user, not globally
// unique).
type DeleteForEveryoneSyncDispatchInput struct {
	SenderUserID        string
	OriginatingDeviceID string
	ReceiverID          string
	ChatID              string
	Messages            []DirectMessageDeleteForEveryoneMessage
}
