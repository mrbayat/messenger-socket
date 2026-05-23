package directmessage

import "context"

// Per-message-item count bounds for one
// DIRECT_MESSAGE_DELETE_FOR_EVERYONE_SYNC request.
//
// The ceiling matches MaxEnvelopesPerMessage (the project-wide
// per-message device cap for DIRECT_MESSAGE_SEND envelopes, which
// also spans receiver + sender-companion entries combined). Six is
// the established hard total across both kinds; keeping the cap
// consistent across delete-for-me, delete-for-everyone, and the
// send envelope means a single config knob promotes them together
// in a future phase if product needs different ceilings.
const (
	MinDeleteForEveryoneMessagesPerEvent = 1
	MaxDeleteForEveryoneMessagesPerEvent = MaxEnvelopesPerMessage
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
//     items (matches the project-wide device-cap; see
//     MaxEnvelopesPerMessage).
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

// DirectMessageDeletedForEveryoneEvent is the OUTBOUND per-device
// fanout payload. Exactly two fields per spec — chatId (so the
// receiving device's UI knows where to apply the deletion) and the
// device-specific ciphertext (which bundles the actual message-IDs
// inside an opaque blob).
//
// IDENTICAL shape for receiver and sender-companion devices: the
// payload does not carry isSenderCompanion / receiverId. The routing
// is server-side; clients receive a deletion tombstone for their
// device and apply it locally.
//
// SenderID identifies WHICH user issued the delete-for-everyone.
// Populated server-side from session.UserID at the dispatcher (read
// from in.SenderUserID — the authenticated user, by definition the
// sender of the original message being deleted). Distinct from
// DirectMessageDeletedForMeEvent (which has no senderId because the
// fanout there is companion-only — every recipient already knows
// the sender is themselves). This event spans two users, so
// receiver devices need to know which user issued the delete.
//
// SenderDeviceID identifies WHICH of the sender's devices originated
// the delete. Populated server-side from session.DeviceID at the
// dispatcher (read from in.OriginatingDeviceID — same value, named
// for its role in the exclusion loop). Never sourced from the
// inbound payload. Identical across receiver and sender-companion
// emits — the routing differs but the field's value is the same.
type DirectMessageDeletedForEveryoneEvent struct {
	ChatID         string `json:"chatId"`
	Ciphertext     string `json:"ciphertext"`
	SenderID       string `json:"senderId"`
	SenderDeviceID string `json:"senderDeviceId"`
}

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
// the dispatcher. Mirrors the delete-for-me sibling's input shape
// with two additions:
//
//   - ReceiverID: target userId for non-companion (receiver) entries.
//     Comes from the validated inbound payload, NOT from the
//     authenticated session (the session owner is the sender).
//   - SenderUserID: target userId for sender-companion entries. The
//     authenticated user is by definition the sender.
//
// OriginatingDeviceID is the device that submitted the request (the
// authenticated socket session's deviceId). The dispatcher MUST
// skip companion entries whose DeviceID matches this value AND ONLY
// FOR companion entries — a bare deviceID check could wrongly drop
// a receiver device with a coincidentally-matching id (deviceIDs are
// per-user, not globally unique).
type DeleteForEveryoneSyncDispatchInput struct {
	SenderUserID        string
	OriginatingDeviceID string
	ReceiverID          string
	ChatID              string
	Messages            []DirectMessageDeleteForEveryoneMessage
}

// DirectMessageDeleteForEveryoneSyncDispatcher fans the per-device
// tombstone ciphertexts out to BOTH the receiver's devices and the
// sender's own companion devices. One emit per device; per-device
// payload via struct-copy-then-mutate; originating device
// (companion-gated) excluded; per-device failure isolation.
//
// Structurally a SIBLING of DirectMessageDeleteForMeSyncDispatcher:
// same fan-out shape, plus the IsSenderCompanion-driven target-user
// routing established by the DIRECT_MESSAGE_SEND envelope refactor.
//
// CURRENT PHASE: realtime-only. Offline-device persistence is a
// future phase (see the TODO markers in the dispatcher
// implementation).
type DirectMessageDeleteForEveryoneSyncDispatcher interface {
	Dispatch(ctx context.Context, in DeleteForEveryoneSyncDispatchInput) error
}
