// Package deviceevent is the domain layer for the device-event
// dispatch substrate (Phase 1 of the E2EE device-event delivery
// system).
//
// What this package defines:
//
//   - EventType: enum of the six initial event types.
//   - DeviceEvent: the standardized wire envelope. ONE Socket.IO
//     channel ("device:event") carries every event type; clients
//     register a single handler and switch on EventType.
//   - Six typed payload structs (MessageNewPayload, etc.) — the
//     per-event contract.
//   - SocketEventName: the fixed Socket.IO channel name.
//   - DeviceRoom + DeviceSeqKey: single-source helpers for the room
//     name and the Redis key used across the dispatcher, sequence
//     service, and connect-hook.
//
// What this package does NOT define:
//
//   - No persistence shape (Phase 2+).
//   - No ACK shape (Phase 3+).
//   - No HELLO / replay shape (Phase 4+).
//   - No chat_seq / causal ordering primitives.
//
// Pure Go — no infrastructure imports.
package deviceevent

import "fmt"

// SocketEventName is the Socket.IO channel name used by the
// device-event dispatcher. It deliberately MATCHES the legacy
// channel (event.MessageChannel = "message") so the existing
// client routing — `socket.on("message", ...)` then switch on
// `data.event` — receives substrate events without any client-side
// change.
//
// The substrate is distinguished on the wire by its WRAPPED
// envelope shape, not by a separate channel:
//
//	{
//	  "event":  "<EventType>",        // legacy outer (response.Success)
//	  "status": "success",
//	  "data": {                        // substrate envelope inside
//	    "device_seq":  <int64>,
//	    "event_type":  "<EventType>",  // redundant with outer "event"
//	    "payload":     { ... },        // per-device application body
//	    "metadata":    { ... },        // optional
//	    "created_at":  <unix ms>
//	  }
//	}
//
// The redundant `event_type` inside `data` is intentional — it
// keeps the substrate's envelope shape self-contained for future
// phases (persistence, replay) that consume the envelope without
// the outer wrapper.
//
// HISTORICAL NOTE: the substrate originally emitted on its own
// channel `"device:event"` per the Phase 1 spec. Aligning with
// the project's "single Socket.IO channel = 'message'" convention
// unblocks the existing client which only listens on "message".
const SocketEventName = "message"

// EventType enumerates the six Phase 1 event types. Wire values
// (uppercase strings) match what clients switch on.
type EventType string

const (
	EventTypeMessageNew    EventType = "MESSAGE_NEW"
	EventTypeMessageEdit   EventType = "MESSAGE_EDIT"
	EventTypeMessageDelete EventType = "MESSAGE_DELETE"
	EventTypeChatCreated   EventType = "CHAT_CREATED"
	EventTypeChatUpdated   EventType = "CHAT_UPDATED"
	EventTypeChatDeleted   EventType = "CHAT_DELETED"

	// EventTypeDirectMessageCleared uses the long-form
	// DIRECT_MESSAGE_CLEARED name on the wire (rather than the
	// substrate's short-form CHAT_CLEARED) because the client
	// already routes on this exact string — preserving the legacy
	// wire contract from before the substrate migration.
	EventTypeDirectMessageCleared EventType = "DIRECT_MESSAGE_CLEARED"

	// EventTypeDirectMessageChatDeleted is the substrate-internal
	// discriminator for the chat-delete-sync companion fanout. Same
	// string value as the wire event name (which is set by the
	// transformer in directmessagedeletechatsync/wire.go via
	// response.Success(...)); the two are formally independent —
	// the transformer fully controls the wire `event` field.
	EventTypeDirectMessageChatDeleted EventType = "DIRECT_MESSAGE_CHAT_DELETED"

	// EventTypeDirectMessageDeletedForMe is the substrate-internal
	// discriminator for the delete-for-me companion fanout. Same
	// pattern as EventTypeDirectMessageChatDeleted — internal enum
	// holds the same string the wire transformer ultimately uses
	// for the public `event` field; the transformer in
	// directmessagedeleteformesync/wire.go owns the wire contract.
	EventTypeDirectMessageDeletedForMe EventType = "DIRECT_MESSAGE_DELETED_FOR_ME"

	// EventTypeDirectMessageDeletedForEveryone is the substrate-
	// internal discriminator for the delete-for-everyone fanout —
	// the dual-user variant that targets BOTH the receiver's
	// devices and the sender's companion devices in a single
	// inbound event. Wire contract owned by the transformer in
	// directmessagedeleteforeveryonesync/wire.go.
	EventTypeDirectMessageDeletedForEveryone EventType = "DIRECT_MESSAGE_DELETED_FOR_EVERYONE"

	// EventTypeDirectMessageDelivered is the substrate-internal
	// discriminator for the RECEIVER-side fanout of
	// DIRECT_MESSAGE_SEND — one per device the receiver has
	// connected. Wire contract owned by the transformer in
	// directmessagedelivery/wire.go.
	EventTypeDirectMessageDelivered EventType = "DIRECT_MESSAGE_DELIVERED"

	// EventTypeDirectMessageSync is the substrate-internal
	// discriminator for the SENDER-COMPANION fanout of
	// DIRECT_MESSAGE_SEND — one per other device of the sender so
	// the message appears across the sender's UI everywhere
	// (excluding the originating device). Wire contract owned by
	// the transformer in directmessagesendersync/wire.go. Distinct
	// from EventTypeDirectMessageDelivered (receiver-side) so
	// clients route directly on `event` rather than comparing
	// senderUserId == currentUserId.
	EventTypeDirectMessageSync EventType = "DIRECT_MESSAGE_SYNC"

	// EventTypeDirectMessageEdited is the substrate-internal
	// discriminator for the RECEIVER-side fanout of EDIT_DIRECT_MESSAGE
	// — to every device of the receiver, skipped when the receiver
	// has blocked the sender. The wire transformer in
	// editdirectmessagedelivery/wire.go produces the public
	// EDIT_DIRECT_MESSAGE payload (receiver wire shape — includes
	// senderUserId).
	//
	// Distinct from EventTypeDirectMessageEditSync (sender-companion
	// side) so the substrate's event_type → wire-transformer mapping
	// is one-to-one. Phase 3 replay needs this property — the wire-
	// transformer registry looks up exactly one transformer per
	// event_type. Mirrors the SEND substrate's
	// Delivered/Sync split.
	EventTypeDirectMessageEdited EventType = "DIRECT_MESSAGE_EDITED"

	// EventTypeDirectMessageEditSync is the substrate-internal
	// discriminator for the SENDER-COMPANION fanout of
	// EDIT_DIRECT_MESSAGE — to every other device of the sender
	// (excluding the originating device), always runs regardless of
	// the receiver's block state. The wire transformer in
	// editdirectmessagesendersync/wire.go produces the public
	// EDIT_DIRECT_MESSAGE_SYNC payload (companion wire shape — omits
	// senderUserId; companion devices belong to the sender).
	//
	// Same string value as the wire event name (which is set by the
	// transformer's response.Success(...) call); the two are formally
	// independent — the transformer fully controls the wire `event`
	// field.
	EventTypeDirectMessageEditSync EventType = "EDIT_DIRECT_MESSAGE_SYNC"

	// EventTypeDirectMessageDeliveredConfirm is the substrate-
	// internal discriminator for the first-delivery confirmation
	// fanout to the ORIGINAL SENDER's devices (every device of the
	// sender renders "✓✓ delivered"). Triggered on the first
	// DIRECT_MESSAGE_DELIVERED_ACK from a receiver-user (cursor
	// advanced vs message-state cache; gated by messagestatecursor).
	//
	// Wire contract owned by the transformer in
	// directmessagedeliveredconfirm/wire.go. Same string value as
	// the wire event name (event.DirectMessageDeliveredConfirm); the
	// two are formally independent — the transformer fully controls
	// the wire `event` field.
	//
	// MIGRATION NOTE: replaces the legacy direct
	// room.UserPersonal(senderID) broadcast that the
	// DIRECT_MESSAGE_DELIVERED_ACK handler used to do inline.
	// Per-device dispatch via EventDispatcher (allocate device_seq
	// → Kafka persist → emit) — same shape as every other
	// substrate-migrated state-sync event.
	EventTypeDirectMessageDeliveredConfirm EventType = "DIRECT_MESSAGE_DELIVERED_CONFIRM"

	// EventTypeDirectMessageSeen is the substrate-internal
	// discriminator for the first-seen broadcast fanout to the
	// ORIGINAL SENDER's devices (every device of the sender flips
	// "delivered" → "seen" for the message). Triggered on the first
	// DIRECT_MESSAGE_SEEN_ACK from a receiver-user (cursor advanced
	// vs message-state cache; gated by messagestatecursor).
	//
	// NAMING ASYMMETRY with DIRECT_MESSAGE_DELIVERED_CONFIRM: the
	// wire event is the UNSUFFIXED DIRECT_MESSAGE_SEEN (NOT
	// _CONFIRM) per the cross-platform spec. Do NOT "fix" the
	// asymmetry — the unsuffixed name is the contract client teams
	// implement against.
	//
	// Wire contract owned by the transformer in
	// directmessageseen/wire.go. Wire payload is MINIMAL — just
	// {deviceEventSeq, chatId, messageId} (the sender's UI already
	// knows everything else; the broadcast just trips one icon
	// transition).
	//
	// MIGRATION NOTE: replaces the legacy direct
	// room.UserPersonal(senderID) broadcast that the
	// DIRECT_MESSAGE_SEEN_ACK handler used to do inline.
	EventTypeDirectMessageSeen EventType = "DIRECT_MESSAGE_SEEN"

	// EventTypeChatPinned is the substrate-internal discriminator
	// for the PIN_CHAT_SYNC companion fanout. Same string value as
	// the wire event name; the two are formally independent — the
	// transformer in pinchatsync/wire.go owns the wire `event`
	// field. Structural twin of EventTypeDirectMessageCleared.
	EventTypeChatPinned EventType = "PIN_CHAT_SYNC"

	// EventTypeChatArchived is the substrate-internal discriminator
	// for the ARCHIVE_CHAT_SYNC companion fanout. Mirrors
	// EventTypeChatPinned's role for the archive event family —
	// same string-equals-wire-name convention; the transformer in
	// archivechatsync/wire.go owns the wire `event` field.
	EventTypeChatArchived EventType = "ARCHIVE_CHAT_SYNC"

	// EventTypeSessionLogout is the substrate-internal discriminator
	// for SESSION_LOGOUT (auth / session-management asked this
	// device to log out). Same string as the wire event name; the
	// transformer in sessionlogout/wire.go owns the wire `event`
	// field. Persisted so an offline device receives it on replay.
	EventTypeSessionLogout EventType = "SESSION_LOGOUT"

	// EventTypeUserSyncContacts is the substrate-internal discriminator
	// for user:sync:contacts (the user's contact list changed; pushed
	// to the user's other devices). Same string as the wire event name;
	// the transformer in usersynccontacts/wire.go owns the wire `event`
	// field. Persisted so an offline device receives it on replay.
	EventTypeUserSyncContacts EventType = "user:sync:contacts"
)

// DeviceEvent is the standardized envelope every device receives.
// One Socket.IO channel ("device:event") wraps every event type —
// clients register a single handler and switch on EventType.
//
// FIELD ROLES:
//
//   - DeviceSeq: per-device monotonic counter allocated by the
//     DeviceSequenceService via Redis INCR. In Phase 2+, clients
//     will use it to detect gaps in delivery and request replay.
//     Phase 1 just records it on the wire.
//
//   - EventType: discriminator. Clients switch on this.
//
//   - Payload: type-specific body. The concrete struct depends on
//     EventType — see the per-event payload structs in this package.
//     Typed at the call site (each example service constructs the
//     right concrete struct); the dispatcher serializes via JSON.
//
//   - Metadata: optional cross-event annotations (trace IDs, etc.).
//
//   - CreatedAt: Unix ms timestamp recorded by the server at
//     dispatch time. NOT a client-supplied value.
type DeviceEvent struct {
	DeviceSeq int64          `json:"device_seq"`
	EventType EventType      `json:"event_type"`
	Payload   any            `json:"payload"`
	Metadata  map[string]any `json:"metadata,omitempty"`
	CreatedAt int64          `json:"created_at"`
}

// MessageNewPayload — per-device body for EventTypeMessageNew. The
// Ciphertext field is encrypted FOR THIS device (E2EE per-device
// fanout); the encryption layer (out of scope here) produces one
// ciphertext per receiving device including the sender's other
// devices for sync.
type MessageNewPayload struct {
	ChatID            string `json:"chat_id"`
	MessageID         string `json:"message_id"`
	SenderUserID      string `json:"sender_user_id"`
	SenderDeviceID    string `json:"sender_device_id"`
	Ciphertext        string `json:"ciphertext"`
	ReplyToMessageID  string `json:"reply_to_message_id,omitempty"`
	IsForward         bool   `json:"is_forward,omitempty"`
	SentAt            int64  `json:"sent_at"`
}

// MessageEditPayload — per-device body for EventTypeMessageEdit.
type MessageEditPayload struct {
	ChatID         string `json:"chat_id"`
	MessageID      string `json:"message_id"`
	SenderUserID   string `json:"sender_user_id"`
	SenderDeviceID string `json:"sender_device_id"`
	Ciphertext     string `json:"ciphertext"`
	EditedAt       int64  `json:"edited_at"`
}

// MessageDeletePayload — per-device body for EventTypeMessageDelete.
// Ciphertext carries the tombstone encrypted for this device (or an
// empty string when delete-for-everyone makes the body opaque).
type MessageDeletePayload struct {
	ChatID         string `json:"chat_id"`
	MessageID      string `json:"message_id"`
	SenderUserID   string `json:"sender_user_id"`
	SenderDeviceID string `json:"sender_device_id"`
	Ciphertext     string `json:"ciphertext"`
	DeletedAt      int64  `json:"deleted_at"`
}

// ChatType discriminates direct vs group chats on the wire. Constants
// match what client SDKs key on.
type ChatType string

const (
	ChatTypeDirect ChatType = "direct"
	ChatTypeGroup  ChatType = "group"
)

// ChatCreatedPayload — per-device body for EventTypeChatCreated.
// Ciphertext carries the chat metadata (name, members, etc.)
// encrypted for this device.
type ChatCreatedPayload struct {
	ChatID          string   `json:"chat_id"`
	ChatType        ChatType `json:"chat_type"`
	CreatorUserID   string   `json:"creator_user_id"`
	CreatorDeviceID string   `json:"creator_device_id"`
	Ciphertext      string   `json:"ciphertext"`
	CreatedAt       int64    `json:"created_at"`
}

// ChatUpdatedPayload — per-device body for EventTypeChatUpdated.
type ChatUpdatedPayload struct {
	ChatID          string `json:"chat_id"`
	UpdaterUserID   string `json:"updater_user_id"`
	UpdaterDeviceID string `json:"updater_device_id"`
	Ciphertext      string `json:"ciphertext"`
	UpdatedAt       int64  `json:"updated_at"`
}

// ChatDeletedPayload — per-device body for EventTypeChatDeleted.
type ChatDeletedPayload struct {
	ChatID          string `json:"chat_id"`
	DeleterUserID   string `json:"deleter_user_id"`
	DeleterDeviceID string `json:"deleter_device_id"`
	Ciphertext      string `json:"ciphertext"`
	DeletedAt       int64  `json:"deleted_at"`
}

// DirectMessageDeliveredPayload — INTERNAL per-device body for
// BOTH EventTypeDirectMessageDelivered (receiver fanout) AND
// EventTypeDirectMessageSync (sender-companion fanout). Same shape
// reaches both wire transformers; the transformers differ only in
// the wire event-name they emit (DIRECT_MESSAGE_DELIVERED vs
// DIRECT_MESSAGE_SYNC) and otherwise produce the IDENTICAL wire
// data shape (DirectMessageDeliveredWirePayload, defined in
// directmessagedelivery/wire.go and imported by the sender-sync
// transformer).
//
// Field-source mapping at the dispatcher call sites:
//   - For receiver-side dispatch, SenderDeviceID comes from
//     in.SenderDeviceID (the authenticated session's deviceId
//     forwarded by the handler).
//   - For sender-companion dispatch, SenderDeviceID comes from
//     in.OriginatingDeviceID — same value (the sender's own
//     authenticated device), named for its role in the sender-sync
//     exclusion loop.
//
// All other fields are identical across both dispatchers and across
// every per-device builder within one dispatch (only Ciphertext
// varies per device).
// JSON tags use lowerCamelCase to match the project's wire / persistence
// convention. The tags determine the field names in BOTH the
// transformer's wire payload output AND the DeviceEventStore-stored payload
// BLOB (which is the json.Marshal of this struct via the dispatcher's
// Phase 2 publish step). Without explicit tags, json.Marshal would
// fall back to Go field names (PascalCase) — wrong for both consumers.
type DirectMessageDeliveredPayload struct {
	MessageID        string `json:"messageId"`
	MessageType      string `json:"messageType"`
	ReplyToMessageID string `json:"replyToMessageId,omitempty"`
	IsForward        bool   `json:"isForward,omitempty"`
	ChatID           string `json:"chatId"`
	Timestamp        int64  `json:"timestamp"`
	ReceiverUserID   string `json:"receiverUserId"`
	SenderUserID     string `json:"senderUserId"`
	SenderDeviceID   string `json:"senderDeviceId"`
	// DisplayName is the sender's display name (from the
	// authenticated session). omitempty so the shared
	// sender-companion (DIRECT_MESSAGE_SYNC) path — which does not
	// populate it — omits the field rather than emitting "".
	DisplayName string `json:"displayName,omitempty"`
	Ciphertext  string `json:"ciphertext"`
}

// DirectMessageSyncPayload — INTERNAL per-device body for
// EventTypeDirectMessageSync (sender-companion fanout only). The
// shared DirectMessageDeliveredPayload field set plus CanSeen, which
// the receiver never gets. CanSeen is false only when the receiver
// has blocked the sender.
//
// Decoders of stored payloads must pre-set CanSeen to true before
// unmarshalling so events persisted before the field existed replay
// as canSeen=true.
type DirectMessageSyncPayload struct {
	DirectMessageDeliveredPayload
	CanSeen bool `json:"canSeen"`
}

// DirectMessageEditedPayload — INTERNAL per-device body for
// EventTypeDirectMessageEdited. Used by BOTH fanouts of
// EDIT_DIRECT_MESSAGE (receiver-side delivery + sender-companion
// sync); the two wire transformers project this same struct into
// two DIFFERENT public shapes (the receiver wire includes
// senderUserId; the companion wire omits it).
//
// Intentionally minimal vs DirectMessageDeliveredPayload: an edit
// does not carry a new messageType, replyToMessageId, isForward,
// or timestamp on the wire. The ciphertext alone (per device,
// end-to-end-encrypted) carries the new message body; clients can
// rebind the local edit timestamp on receipt.
//
// Field-source mapping at the dispatcher call sites:
//   - For receiver-side dispatch, SenderDeviceID comes from
//     in.SenderDeviceID (the authenticated session's deviceId
//     forwarded by the handler).
//   - For sender-companion dispatch, SenderDeviceID comes from
//     in.OriginatingDeviceID — same value (the sender's own
//     authenticated device), named for its role in the
//     sender-sync exclusion loop.
type DirectMessageEditedPayload struct {
	MessageID      string `json:"messageId"`
	ChatID         string `json:"chatId"`
	ReceiverUserID string `json:"receiverUserId"`
	SenderUserID   string `json:"senderUserId"`
	SenderDeviceID string `json:"senderDeviceId"`
	Ciphertext     string `json:"ciphertext"`
}

// DirectMessageDeletedForEveryonePayload — INTERNAL per-device body
// for EventTypeDirectMessageDeletedForEveryone. Dual-user fanout
// (every recipient device belongs to EITHER the sender — companion
// sync — OR the receiver — chat-partner delivery), so SenderID is
// required on the wire so receiver devices can identify which user
// initiated the delete; the routing-direction discriminator
// (IsSenderCompanion) is server-side-only and never reaches the
// wire.
//
// This is the substrate's internal T (what builders return). The
// transformer in directmessagedeleteforeveryonesync/wire.go maps
// this into the public wire payload (adding deviceEventSeq from
// the envelope; preserving the existing wire field names chatId,
// ciphertext, senderId, senderDeviceId verbatim).
type DirectMessageDeletedForEveryonePayload struct {
	ChatID         string `json:"chatId"`
	SenderID       string `json:"senderId"`
	SenderDeviceID string `json:"senderDeviceId"`
	Ciphertext     string `json:"ciphertext"`
}

// DirectMessageDeletedForMePayload — INTERNAL per-device body for
// EventTypeDirectMessageDeletedForMe. Companion-only fanout (every
// recipient device belongs to the same user who initiated the
// delete-for-me), so SenderUserID is omitted — implied by routing.
//
// This is the substrate's internal T (what builders return). The
// transformer in directmessagedeleteformesync/wire.go maps this
// into the public wire payload (adding deviceEventSeq from the
// envelope; preserving the existing wire field names chatId,
// ciphertext, senderDeviceId verbatim).
type DirectMessageDeletedForMePayload struct {
	ChatID         string `json:"chatId"`
	SenderDeviceID string `json:"senderDeviceId"`
	Ciphertext     string `json:"ciphertext"`
}

// DirectMessageChatDeletedPayload — INTERNAL per-device body for
// EventTypeDirectMessageChatDeleted. Companion-only fanout (every
// recipient device belongs to the same user who initiated the
// chat-delete), so SenderUserID is omitted — implied by routing.
//
// This is the substrate's internal T (what builders return). The
// transformer in directmessagedeletechatsync/wire.go maps this
// into the public wire payload (adding deviceEventSeq from the
// envelope; preserving the existing wire field names ciphertext +
// senderDeviceId verbatim).
//
// DEVIATION from the other chat-* substrate payloads: no chat_id
// field — the chat being deleted is encoded inside Ciphertext.
// Same legacy contract as DirectMessageClearedPayload (the
// chat-delete-sync flow had no chat_id on the wire before
// migration; preserved here).
type DirectMessageChatDeletedPayload struct {
	SenderDeviceID string `json:"senderDeviceId"`
	Ciphertext     string `json:"ciphertext"`
}

// DirectMessageClearedPayload — per-device body for
// EventTypeDirectMessageCleared. Companion-only fanout (every
// recipient device belongs to the same user who initiated the
// clear), so SenderUserID is omitted — implied by routing.
//
// DEVIATION from the other chat-* payloads: there is NO chat_id
// field. The chat identifier is encoded inside Ciphertext and
// decrypted client-side. This preserves the contract established
// by the legacy DIRECT_MESSAGE_CLEARED event when this flow was
// migrated to the substrate — the inbound DIRECT_MESSAGE_CLEAR_SYNC
// payload also has no chat_id (it's a top-level array of per-device
// ciphertexts), so the dispatcher has none to forward. Future
// clients can extract the chat_id from Ciphertext after decryption.
type DirectMessageClearedPayload struct {
	SenderDeviceID string `json:"senderDeviceId"`
	Ciphertext     string `json:"ciphertext"`
	ClearedAt      int64  `json:"clearedAt"`
}

// DirectMessageDeliveredConfirmPayload — INTERNAL per-device body
// for EventTypeDirectMessageDeliveredConfirm. Companion-style
// fanout to the ORIGINAL SENDER's devices when the receiver's
// delivered cursor advances (gated by messagestatecursor).
//
// SAME payload for every sender device (no per-device variation):
// the receiver-side ack identifies who acked, the same
// {chatId, lastDeliveredMsgId, userId, deviceId, status} reaches
// every sender device so each can render "✓✓ delivered" with
// per-device granularity if it cares.
//
// FIELD ROLES:
//
//   - ChatID: identifies the conversation.
//   - LastDeliveredMsgID: the receiver's delivered cursor — wire
//     field "lastDeliveredMsgId". Messages at or before this id
//     are considered delivered by the acking user.
//   - UserID: the RECEIVER's userId (who acked) — wire field
//     "userId", semantically "the receiver-user whose device acked".
//   - DeviceID: the RECEIVER's deviceId (which specific device
//     acked) — wire field "deviceId", semantically "the
//     receiver-device that acked".
//   - Status: the AckType as a string ("DELIVERED" today, room
//     for "SEEN" later via the same substrate path).
//
// Wire contract owned by the transformer in
// directmessagedeliveredconfirm/wire.go: adds deviceEventSeq.
//
// Status is `string` (not directmessage.AckType) to keep this
// substrate package free of cross-domain imports — wire-equivalent
// either way (both serialize as "DELIVERED").
type DirectMessageDeliveredConfirmPayload struct {
	ChatID             string `json:"chatId"`
	LastDeliveredMsgID string `json:"lastDeliveredMsgId"`
	UserID             string `json:"userId"`
	DeviceID           string `json:"deviceId"`
	Status             string `json:"status"`
}

// DirectMessageSeenPayload — INTERNAL per-device body for
// EventTypeDirectMessageSeen. Companion-style fanout to the
// ORIGINAL SENDER's devices when the receiver's seen cursor
// advances (gated by messagestatecursor).
//
// MINIMAL by cross-platform-spec design — just chatId +
// lastSeenMsgId (the receiver's seen cursor; messages at or
// before this id are considered seen). Asymmetric with
// DirectMessageDeliveredConfirmPayload (which carries
// user/device/status). Intentional: the sender's UI already knows the
// chat and messages; the SEEN broadcast just flips icons. Do NOT add
// UserID / DeviceID / Status here — that would expand the wire
// contract beyond what the spec allows.
//
// Wire contract owned by the transformer in
// directmessageseen/wire.go: adds deviceEventSeq.
type DirectMessageSeenPayload struct {
	ChatID        string `json:"chatId"`
	LastSeenMsgID string `json:"lastSeenMsgId"`
}

// ChatPinnedPayload — INTERNAL per-device body for
// EventTypeChatPinned. Companion-only fanout (every recipient
// device belongs to the same user who initiated the pin), so
// SenderUserID is omitted — implied by routing.
//
// DEVIATION from the direct-message companion payloads: no chatId
// — the chat being pinned is encoded inside Ciphertext and
// decrypted client-side. Mirrors DirectMessageClearedPayload's
// shape exactly; the two events have IDENTICAL persistence
// footprints, differentiated only by event_type at replay time.
//
// PinnedAt is the server-side wall-clock at dispatch time.
// Excluded from the wire payload by the transformer (the legacy
// contract is three fields only — deviceEventSeq + senderDeviceId
// + ciphertext); kept on the internal payload for observability
// and possible future use.
type ChatPinnedPayload struct {
	SenderDeviceID string `json:"senderDeviceId"`
	Ciphertext     string `json:"ciphertext"`
	PinnedAt       int64  `json:"pinnedAt"`
}

// ChatArchivedPayload — INTERNAL per-device body for
// EventTypeChatArchived. Companion-only fanout (every recipient
// device belongs to the same user who initiated the archive), so
// SenderUserID is omitted — implied by routing.
//
// Structural twin of ChatPinnedPayload: same shape, same
// persistence footprint, differentiated from pin only at replay
// time via event_type. The chat being archived is encoded inside
// Ciphertext; the gateway never decrypts.
//
// ArchivedAt is server-side wall-clock at dispatch time. Excluded
// from the wire payload by the transformer (the contract is three
// fields only — deviceEventSeq + senderDeviceId + ciphertext);
// kept on the internal payload for observability and possible
// future use.
type ChatArchivedPayload struct {
	SenderDeviceID string `json:"senderDeviceId"`
	Ciphertext     string `json:"ciphertext"`
	ArchivedAt     int64  `json:"archivedAt"`
}

// SessionLogoutPayload is the INTERNAL per-device body for
// EventTypeSessionLogout. The Kafka trigger is a nudge with no
// application fields — the event itself is the instruction. An
// empty struct still JSON-encodes as `{}` so DeviceEventStore
// has a well-formed payload BLOB for replay.
type SessionLogoutPayload struct{}

// UserSyncContactsPayload is the INTERNAL per-device body for
// EventTypeUserSyncContacts. Every target device gets the same
// contacts list (no per-device ciphertext).
type UserSyncContactsPayload struct {
	Contacts []UserSyncContact `json:"contacts"`
}

// UserSyncContact is one contact entry inside UserSyncContactsPayload.
// JSON tags match the user-contacts-updated Kafka contract and the
// user:sync:contacts wire contract field-for-field.
type UserSyncContact struct {
	ContactUserID      string `json:"contactUserId"`
	DirectChatID       string `json:"directChatId"`
	ContactPhone       string `json:"contactPhone"`
	ContactDisplayName string `json:"contactDisplayName"`
}

// DeviceRoom returns the Socket.IO room name a device joins on
// connect AND that the dispatcher emits to. Single-source helper —
// any string-literal construction of "device:..." elsewhere is a
// bug (the connect-hook and the dispatcher MUST agree on the
// format).
//
// Format: device:{deviceID}
//
// Distinct from room.UserDevice (which is user:room:{userId}:device:
// {deviceId}, used by the legacy emitters). The new Phase 1
// dispatcher uses this slimmer device-only room exclusively.
func DeviceRoom(deviceID string) string {
	return fmt.Sprintf("device:%s", deviceID)
}

// DeviceSeqKey returns the Redis key for a device's monotonic
// sequence counter. Single-source helper — any string-literal
// construction of "device_seq:..." elsewhere is a bug.
//
// Format: device_seq:{deviceID}
func DeviceSeqKey(deviceID string) string {
	return fmt.Sprintf("device_seq:%s", deviceID)
}
