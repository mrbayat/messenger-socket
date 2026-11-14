// Package deviceevent is the domain layer for the device-event
// dispatch substrate (Phase 1 of the E2EE device-event delivery
// system).
//
// What this package defines:
//
//   - EventType: enum of the substrate event types.
//   - DeviceEvent: the standardized wire envelope. ONE Socket.IO
//     channel ("device:event") carries every event type; clients
//     register a single handler and switch on EventType.
//   - One typed payload struct per event type — the per-event
//     contract.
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

// EventType enumerates the substrate event types. Each value is the
// discriminator persisted with the event and used to pick the wire
// transformer on replay.
type EventType string

const (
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

	// EventTypeChatFolderSynced — companion fanout of
	// chat:folder:sync. Same string as the wire event.
	EventTypeChatFolderSynced EventType = "chat:folder:sync"

	// EventTypeChatLockStateSynced — companion fanout of
	// chat:lock:state. Wire event is chat:lock:state:sync
	// (distinct from the inbound chat:lock:state name).
	EventTypeChatLockStateSynced EventType = "chat:lock:state:sync"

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

	// EventTypeGroupMessageDelivered is the substrate-internal
	// discriminator for group:message:delivered (group-wide delivered
	// tick for the sender). Same string as the wire event name; the
	// transformer in groupmessagereceipt/wire.go owns the wire `event`
	// field. Persisted so an offline sender device receives it on replay.
	EventTypeGroupMessageDelivered EventType = "group:message:delivered"

	// EventTypeGroupMessageRead is the substrate-internal discriminator
	// for group:message:read (group-wide read tick for the sender).
	// Same string as the wire event name; the transformer in
	// groupmessagereceipt/wire.go owns the wire `event` field.
	// Persisted so an offline sender device receives it on replay.
	EventTypeGroupMessageRead EventType = "group:message:read"

	// EventTypeCallIncoming is the realtime discriminator for
	// call:incoming (CALL_START rang one callee device). Same string as
	// the wire event name; the transformer in callincomingpersist/wire.go
	// owns the wire `event` field. Only rows persisted before
	// EventTypeCallIncomingOffline existed carry it in the store.
	EventTypeCallIncoming EventType = "call:incoming"

	// EventTypeCallIncomingOffline is the event_type persisted in the
	// DeviceEventStore for call:incoming, named for the case it serves:
	// delivering the ring to a device that was offline, via replay.
	// Replay emits it as call:incoming:offline (realtime stays
	// call:incoming); the client checks call:status before ringing a
	// replayed call.
	EventTypeCallIncomingOffline EventType = "call:incoming:offline"
)

// DeviceEvent is the standardized envelope every device receives.
// One Socket.IO channel ("device:event") wraps every event type —
// clients register a single handler and switch on EventType.
//
// FIELD ROLES:
//
//   - DeviceSeq: per-device monotonic counter assigned by the
//     DeviceEventStore on AppendBatch. Clients send the highest
//     applied value as lastDeviceEventSeq to drive replay.
//
//   - EventType: discriminator. Clients switch on this.
//
//   - Payload: type-specific body. The concrete struct depends on
//     EventType — see the per-event payload structs in this package.
//     Typed at the call site (each dispatcher constructs the right
//     concrete struct); the dispatcher serializes via JSON.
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
// envelope). ChatID is the only field: every companion device gets
// the same payload.
type DirectMessageChatDeletedPayload struct {
	ChatID string `json:"chatId"`
}

// DirectMessageClearedPayload — per-device body for
// EventTypeDirectMessageCleared. Companion-only fanout (every
// recipient device belongs to the same user who initiated the
// clear), so SenderUserID is omitted — implied by routing.
//
// Every companion device gets the same payload. ClearedAt is stored
// but kept off the wire; only chatId reaches the client.
type DirectMessageClearedPayload struct {
	ChatID    string `json:"chatId"`
	ClearedAt int64  `json:"clearedAt"`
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

// ChatFolderSyncedPayload — INTERNAL per-device body for
// EventTypeChatFolderSynced. Companion-only fanout (every recipient
// device belongs to the same user who initiated the sync), so
// SenderUserID is omitted — implied by routing.
//
// Structural twin of ChatArchivedPayload: same shape, same
// persistence footprint. Folder titles and chat ids are encoded
// inside Ciphertext; the gateway never decrypts.
//
// SyncedAt is server-side wall-clock at dispatch time. Excluded
// from the wire payload by the transformer (the contract is three
// fields only — deviceEventSeq + senderDeviceId + ciphertext);
// kept on the internal payload for observability and possible
// future use.
type ChatFolderSyncedPayload struct {
	SenderDeviceID string `json:"senderDeviceId"`
	Ciphertext     string `json:"ciphertext"`
	SyncedAt       int64  `json:"syncedAt"`
}

// ChatLockStateSyncedPayload — INTERNAL per-device body for
// EventTypeChatLockStateSynced. Companion-only fanout (every
// recipient device belongs to the same user who initiated the
// sync), so SenderUserID is omitted — implied by routing.
//
// Structural twin of ChatFolderSyncedPayload. Lock-state content
// is encoded inside Ciphertext; the gateway never decrypts.
// SyncedAt is kept internal; the wire transformer drops it.
type ChatLockStateSyncedPayload struct {
	SenderDeviceID string `json:"senderDeviceId"`
	Ciphertext     string `json:"ciphertext"`
	SyncedAt       int64  `json:"syncedAt"`
}

// SessionLogoutPayload is the INTERNAL per-device body for
// EventTypeSessionLogout. The Kafka trigger is a nudge with no
// application fields — the event itself is the instruction. An
// empty struct still JSON-encodes as `{}` so DeviceEventStore
// has a well-formed payload BLOB for replay.
type SessionLogoutPayload struct{}

// UserSyncContactsPayload is the INTERNAL per-device body for
// EventTypeUserSyncContacts. Every target device gets the same
// payload (no per-device ciphertext). RemoveContacts and ChangeType
// are absent from rows persisted before they existed and decode as
// nil / "".
type UserSyncContactsPayload struct {
	Contacts       []UserSyncContact `json:"contacts"`
	RemoveContacts []string          `json:"removeContacts"`
	ChangeType     string            `json:"changeType"`
}

// GroupMessageReceiptPayload is the INTERNAL per-device body for
// EventTypeGroupMessageDelivered and EventTypeGroupMessageRead.
// Every sender device gets the same payload. Status is 1 (delivered)
// or 2 (read). TimestampMs is the Kafka envelope time as Unix ms.
type GroupMessageReceiptPayload struct {
	GroupID                string `json:"groupId"`
	MessageID              string `json:"messageId"`
	Status                 uint8  `json:"status"`
	ExpectedRecipientCount int    `json:"expectedRecipientCount"`
	TimestampMs            int64  `json:"timestampMs"`
}

// CallIncomingPayload is the INTERNAL per-device body for
// EventTypeCallIncoming. Holds every call:incoming wire field except
// deviceEventSeq; only Ciphertext varies per device. Timestamp is the
// server time of CALL_START (Unix ms); rows persisted before it existed
// decode it as 0.
type CallIncomingPayload struct {
	CallRoomID        string `json:"callRoomId"`
	CallerID          string `json:"callerId"`
	CallerDeviceID    string `json:"callerDeviceId"`
	CallerDisplayName string `json:"callerDisplayName"`
	CallType          string `json:"callType"`
	Ciphertext        string `json:"ciphertext"`
	Timestamp         int64  `json:"timestamp"`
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
