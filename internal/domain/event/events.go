// Package event holds the canonical event-name constants the gateway
// understands. Centralising them in the domain layer prevents typos in
// handler registration and gives every layer (use cases, transport,
// metrics) a single source of truth.
//
// Naming convention: SCREAMING_SNAKE_CASE matches the TypeScript client
// contract so the same identifier appears unchanged on both sides of
// the wire.
package event

// Wire-level constants.
const (
	// MessageChannel is the fixed Socket.IO event-name on which the
	// gateway emits every server → client frame. The actual event type
	// (HEARTBEAT_ACK, MESSAGE_SENT, ...) lives inside ResponsePayload.Event.
	// Pinning the channel name here means application code cannot
	// accidentally bypass the contract — see internal/application/port/
	// emitter_port.go for enforcement.
	MessageChannel = "message"
)

// Cross-cutting server-error events. Every error response over the
// WebSocket wire MUST use exactly one of these three event names.
// Payload is ALWAYS the empty object {} — the event name is the sole
// signal the client receives. No field-level validation detail, no
// internal error message, no stack trace, no debug metadata is ever
// included. Server-side observability captures the detail; the
// client gets only the categorical signal.
//
// Handler bodies MUST NOT build error envelopes directly. They route
// through SocketErrorResponder (domain/socketio) — the factory there
// is the only way to construct the envelope, and the factory cannot
// accept data fields. The leakage paths are structurally absent, not
// merely policed.
const (
	// BadRequest is emitted when the client sent a malformed or
	// invalid request: undecodable payload, missing required field,
	// invalid enum, exceeded device cap, unsupported chat type,
	// etc. The client's appropriate action is to fix the request
	// and retry.
	BadRequest = "BAD_REQUEST"

	// InternalServerError is the catch-all for panics and
	// unexpected server-side failures (Redis outage, gRPC failure,
	// Kafka publish failure, etc.). Used by the WithErrorRecovery
	// wrapper and by use cases that hit infrastructure errors. The
	// client's only valid action is to retry.
	InternalServerError = "INTERNAL_SERVER_ERROR"

	// NotFound is emitted by the dispatcher when the client sends
	// an event name with no registered handler. Single source of
	// "I don't recognize that event" — a silent drop would leave
	// clients guessing whether the server received the request.
	NotFound = "NOT_FOUND"

	// AccessDenied is emitted by the authentication middleware when
	// the socket's session is missing, mismatched, or revoked. The
	// inner event handler does NOT run. Payload is the empty data
	// object — the client never learns WHY (missing session vs.
	// userID mismatch vs. server-side revocation). The actionable
	// signal is "re-authenticate or stop." Distinct from
	// InternalServerError (infra failure during the auth check) so
	// a transient Redis blip doesn't masquerade as "your session
	// was revoked."
	AccessDenied = "ACCESS_DENIED"
)

// Auth-lifecycle events. These mirror the cross-platform auth contract
// verbatim, so they intentionally use the client's namespaced
// colon-delimited naming rather than SCREAMING_SNAKE — the identifier
// appears unchanged on both sides of the wire, same discipline as every
// other event constant here.
const (
	// AccessTokenExpired is emitted by the per-event auth guard when a
	// connected socket's access token has passed its expiry. It fires
	// in BOTH grace tiers: within the configured grace window (the
	// event is still processed and the socket stays connected) and past
	// it (the socket is then disconnected). The client's action is to
	// refresh its access token and send AccessTokenResume.
	AccessTokenExpired = "auth:access-token:expired"

	// AccessTokenResume is an INBOUND (client → server) event. After
	// receiving AccessTokenExpired the mobile client refreshes its
	// access token and sends the new one here as { "accessToken": "<JWT>" }.
	// The gateway re-validates the token and syncs the session's expiry
	// to it, resuming the connection without a reconnect. Mobile-only.
	AccessTokenResume = "auth:access-token:resume"
)

// Heartbeat events.
const (
	// Heartbeat is sent by the client to verify the connection is alive.
	// The gateway replies with HeartbeatAck on the same socket.
	Heartbeat = "HEARTBEAT"

	// HeartbeatAck acknowledges a Heartbeat. Sent server → client only.
	HeartbeatAck = "HEARTBEAT_ACK"
)

// App-lifecycle events. Separate from HEARTBEAT: a background socket
// may keep the connection alive (and refresh routing TTL) without
// being presence-visible. Wire names follow the colon-delimited
// convention used by auth: / sync:device: / user:presence:.
const (
	// AppState is sent by the client when the app moves between
	// foreground and background. Payload: { "appState": "foreground" |
	// "background" }. appState is optional — omitted / empty defaults
	// to foreground. The gateway updates session.Active and publishes
	// device-online / device-offline accordingly.
	AppState = "app:state"

	// AppStateAck acknowledges a valid AppState. Sent server → client
	// only; data is {}.
	AppStateAck = "app:state:ack"
)

// Chat-join events.
const (
	// ChatJoin is sent by the client when it opens a chat. The gateway
	// joins the requester's per-chat room, resolves privacy-gated
	// presence, and emits ChatJoinAck on the same socket.
	ChatJoin = "CHAT_JOIN"

	// ChatJoinAck acknowledges a ChatJoin. Sent server → client only;
	// payload carries the target user's presence (subject to privacy).
	ChatJoinAck = "CHAT_JOIN_ACK"

	// ChatLeave is sent by the client when it closes a chat. The
	// gateway drops the requester from the per-chat room and
	// deactivates the user-in-chat membership in the active-chat
	// session store. Fire-and-forget — no ACK is emitted.
	ChatLeave = "CHAT_LEAVE"
)

// Direct-message events.
const (
	// DirectMessageSend is sent by the client to publish a direct
	// chat message (with per-device E2E ciphertexts). The handler
	// validates the payload, emits a structured ack to the sender,
	// and fans out per-device delivery + sender-companion sync.
	// Realtime-only — no server-side durable record on this path.
	DirectMessageSend = "DIRECT_MESSAGE_SEND"

	// EditDirectMessage is the inbound event the client sends to edit
	// an existing direct-message. Same wire-name as the receiver-side
	// fanout — directionality is the discriminator (client → server
	// for inbound; server → receiver devices for the fanout). The
	// handler validates, captures the authenticated sender identity,
	// checks block-state, and fans the edit out to BOTH the receiver's
	// devices (receiver fanout, may be blocked) AND the sender's
	// companion devices (always runs — sender's other devices must
	// reflect their own edit regardless of the receiver's block-state).
	EditDirectMessage = "EDIT_DIRECT_MESSAGE"

	// EditDirectMessageResponse is the server-side acknowledgment of
	// a successfully-accepted EDIT_DIRECT_MESSAGE request. Server →
	// originating socket only. Minimal payload by design — just
	// {chatId, messageId} — the originating client already knows what
	// it asked to edit; the ack just confirms the gateway accepted it.
	// Fires even on a blocked-receiver path (block is invisible to the
	// sender per messenger UX convention).
	EditDirectMessageResponse = "EDIT_DIRECT_MESSAGE_RESPONSE"

	// DirectMessageSendResponse is the server-side acknowledgment of
	// a successfully-validated DIRECT_MESSAGE_SEND request. Server →
	// originating socket only (NOT the user's personal room — single
	// device, the one that sent the request). Carries the
	// server-generated messageId (UUIDv7) and the client's original
	// messageId preserved as clientMessageId so the client can
	// correlate its optimistic-send entry with the server's
	// authoritative record.
	DirectMessageSendResponse = "DIRECT_MESSAGE_SEND_RESPONSE"

	// MIGRATION NOTE: DirectMessageDelivered and DirectMessageSync
	// were the legacy outbound event-name constants for the
	// DIRECT_MESSAGE_SEND fanout (receiver-side delivery + sender-
	// companion sync). Both flows have been migrated to the Phase 1
	// device-event substrate; the wire-name strings live in the
	// event-specific modules
	// (directmessagedelivery.WireEventDirectMessageDelivered,
	//  directmessagesendersync.WireEventDirectMessageSync —
	// same values "DIRECT_MESSAGE_DELIVERED" and
	// "DIRECT_MESSAGE_SYNC"). The wire contract is unchanged
	// (only deviceEventSeq added to data); these constants are no
	// longer referenced anywhere and have been removed.

	// DirectMessageDeliveredAck is the receiver-side acknowledgement
	// event. The receiver's device emits it on receipt of a
	// DIRECT_MESSAGE_DELIVERED; the gateway echoes the same event
	// name back to the acking socket as a structural round-trip
	// confirmation. Both directions share this constant because the
	// wire-level Socket.IO event name is the same — only the
	// direction differs.
	DirectMessageDeliveredAck = "DIRECT_MESSAGE_DELIVERED_ACK"

	// DirectMessageDeliveredConfirm is broadcast to the ORIGINAL
	// SENDER's live sessions on the first DIRECT_MESSAGE_DELIVERED_ACK
	// from any of the receiver's devices. Data: chatId,
	// lastDeliveredMsgId.
	//
	// Idempotency: fanout and Kafka publish only when the receiver's
	// delivered cursor advances (gated by chatstateack).
	// Subsequent acks with the same or older cursor get the local
	// echo but do NOT re-broadcast.
	DirectMessageDeliveredConfirm = "DIRECT_MESSAGE_DELIVERED_CONFIRM"

	// DirectMessageSeenAck is the receiver-side read-receipt event.
	// The receiver's device emits it when the user opens / scrolls
	// past the message in the chat UI; the gateway echoes the same
	// event name back to the acking socket as a structural
	// round-trip confirmation. Both directions share this constant
	// because the wire-level event name is the same; only the
	// direction differs.
	//
	// Structurally parallel to DirectMessageDeliveredAck — same flow,
	// same idempotency primitive.
	DirectMessageSeenAck = "DIRECT_MESSAGE_SEEN_ACK"

	// DirectMessageSeen is broadcast to the ORIGINAL SENDER's
	// personal room on the first DIRECT_MESSAGE_SEEN_ACK from any of
	// the receiver's devices. Minimal payload by design: just
	// {chatId, messageId} — the sender's UI already knows the chat
	// and message; the broadcast just flips one icon from
	// "delivered" to "seen".
	//
	// NAMING ASYMMETRY with DirectMessageDeliveredConfirm: this
	// event is INTENTIONALLY not _CONFIRM-suffixed. Per cross-
	// platform spec, the SEEN-side broadcast is the unsuffixed
	// DIRECT_MESSAGE_SEEN; client teams implement against this
	// exact wire name. Do NOT "fix" the asymmetry by adding
	// _CONFIRM — that would diverge from the published contract.
	DirectMessageSeen = "DIRECT_MESSAGE_SEEN"

	// DirectMessageSeenSync is the receiver-side companion notify.
	// After the first cursor-advancing DIRECT_MESSAGE_SEEN_ACK, the
	// gateway RouteToUser's this to every live session of the
	// acking user so their other devices (e.g. mobile) can drop
	// unread for that chat. Distinct from DirectMessageSeen, which
	// is for the ORIGINAL SENDER's ticks.
	//
	// Payload: {chatId, lastSeenMsgId, deviceId}. The originating
	// device also receives the frame and ignores it when deviceId
	// is its own.
	DirectMessageSeenSync = "DIRECT_MESSAGE_SEEN_SYNC"

	// DirectMessageDeleteForMeSync is sent by the originating device
	// when the user deletes messages "for me" on that device. The
	// payload carries per-device-encrypted tombstone ciphertexts for
	// the user's companion devices; the gateway fans each ciphertext
	// out to its target device room (excluding the originating
	// device) so every device's UI reflects the deletion.
	//
	// The per-device tombstones are persisted in ONE DeviceEventStore
	// AppendBatch (no idempotency keys) before the ack, then emitted
	// with the store-assigned deviceEventSeq; no Kafka. Only the
	// user's OWN devices are targets.
	DirectMessageDeleteForMeSync = "DIRECT_MESSAGE_DELETE_FOR_ME_SYNC"

	// DirectMessageDeleteForMeSyncAck acknowledges receipt of a
	// DIRECT_MESSAGE_DELETE_FOR_ME_SYNC request to the originating
	// socket. Minimal payload by design: just {chatId} — the
	// originating client already knows which messages it asked to
	// delete; the ack confirms the gateway accepted the request.
	DirectMessageDeleteForMeSyncAck = "DIRECT_MESSAGE_DELETE_FOR_ME_SYNC_ACK"

	// MIGRATION NOTE: DirectMessageDeletedForMe was the legacy
	// outbound event-name constant for the delete-for-me-sync
	// fanout. The flow has been migrated to the Phase 1 device-
	// event substrate; the wire-name string lives in the event-
	// specific module
	// (directmessagedeleteformesync.WireEventDirectMessageDeletedForMe,
	// same value "DIRECT_MESSAGE_DELETED_FOR_ME"). The wire
	// contract is unchanged; this constant is no longer referenced
	// anywhere and has been removed.

	// DirectMessageDeleteForEveryoneSync is sent by the originating
	// (sender) device when the user deletes messages "for everyone"
	// on that device. The payload carries per-device-encrypted
	// tombstone ciphertexts for BOTH the receiver's devices AND the
	// sender's own companion devices, discriminated per-item by
	// IsSenderCompanion. The gateway routes each ciphertext to its
	// target UserDevice room (sender-companion → senderUserId's
	// room; receiver → receiverId's room); the originating device is
	// excluded.
	//
	// The per-device tombstones are persisted in ONE DeviceEventStore
	// AppendBatch (no idempotency keys) before the ack, then emitted
	// with the store-assigned deviceEventSeq; no Kafka. Two-user
	// routing via IsSenderCompanion.
	DirectMessageDeleteForEveryoneSync = "DIRECT_MESSAGE_DELETE_FOR_EVERYONE_SYNC"

	// DirectMessageDeleteForEveryoneSyncAck acknowledges receipt of a
	// DIRECT_MESSAGE_DELETE_FOR_EVERYONE_SYNC request to the
	// originating socket. Minimal payload: just {chatId}.
	DirectMessageDeleteForEveryoneSyncAck = "DIRECT_MESSAGE_DELETE_FOR_EVERYONE_SYNC_ACK"

	// MIGRATION NOTE: DirectMessageDeletedForEveryone was the legacy
	// outbound event-name constant for the delete-for-everyone
	// fanout (dual-user: receiver devices + sender-companion
	// devices). The flow has been migrated to the Phase 1
	// device-event substrate; the wire-name string lives in the
	// event-specific module
	// (directmessagedeleteforeveryonesync.WireEventDirectMessageDeletedForEveryone,
	// same value "DIRECT_MESSAGE_DELETED_FOR_EVERYONE"). The wire
	// contract is unchanged; this constant is no longer referenced
	// anywhere and has been removed.

	// DirectMessageClearSync is sent by the originating device when
	// the user clears a direct chat on that device. The payload is a
	// TOP-LEVEL JSON ARRAY of per-device {deviceId, ciphertext}
	// entries — there is no wrapping object and no chatId at the
	// wire level. The chat being cleared is encoded INSIDE each
	// device's ciphertext (the client decrypts to learn which chat
	// to clear). The gateway routes the ciphertexts; it does not
	// need to know which chat is affected.
	//
	// The per-device events are persisted in ONE DeviceEventStore
	// AppendBatch (store event_type DIRECT_MESSAGE_CLEARED, no
	// idempotency keys) before the ack, then emitted with the
	// store-assigned deviceEventSeq under this same wire name; no
	// Kafka. Only the user's OWN devices are targets.
	//
	// Companion-only variant — same targets as
	// DirectMessageDeleteForMeSync; ciphertext-only payload.
	DirectMessageClearSync = "DIRECT_MESSAGE_CLEAR_SYNC"

	// DirectMessageClearSyncAck acknowledges receipt of a
	// DIRECT_MESSAGE_CLEAR_SYNC request to the originating socket.
	// Empty payload by spec — data is {}. The originating client
	// already knows what it asked to clear; the ack just confirms
	// the gateway accepted the request.
	DirectMessageClearSyncAck = "DIRECT_MESSAGE_CLEAR_SYNC_ACK"

	// MIGRATION NOTE: DirectMessageCleared was the legacy outbound
	// event-name constant for the clear-sync fanout on the "message"
	// channel. The clear-sync flow has been migrated to the Phase 1
	// device-event substrate (deviceevent.EventTypeDirectMessageCleared on
	// the "device:event" channel); this constant is no longer
	// emitted anywhere and has been removed.

	// DirectMessageDeleteChatSync is sent by the originating device
	// when the user deletes an entire direct chat on that device.
	// The payload is a TOP-LEVEL JSON ARRAY of per-device
	// {deviceId, ciphertext} entries — no wrapping object and no
	// chatId at the wire level. The chat being deleted is encoded
	// INSIDE each device's ciphertext.
	//
	// The per-device events are persisted in ONE DeviceEventStore
	// AppendBatch (no idempotency keys) before the ack, then emitted
	// with the store-assigned deviceEventSeq; no Kafka. Only the
	// user's OWN devices are targets.
	//
	// Companion-only variant — same targets as DirectMessageClearSync,
	// just for a different chat-level action.
	// Distinct from DirectMessageDeleteForMeSync / ForEveryoneSync,
	// which delete specific MESSAGES (have chatId + per-message
	// wrapping objects); this one deletes the entire chat.
	DirectMessageDeleteChatSync = "DIRECT_MESSAGE_DELETE_CHAT_SYNC"

	// DirectMessageDeleteChatSyncAck acknowledges receipt of a
	// DIRECT_MESSAGE_DELETE_CHAT_SYNC request to the originating
	// socket. Empty payload by spec — data is {}.
	DirectMessageDeleteChatSyncAck = "DIRECT_MESSAGE_DELETE_CHAT_SYNC_ACK"

	// MIGRATION NOTE: DirectMessageChatDeleted was the legacy
	// outbound event-name constant for the chat-delete-sync fanout.
	// The chat-delete-sync flow has been migrated to the Phase 1
	// device-event substrate; the wire-name string lives in the
	// event-specific module
	// (directmessagedeletechatsync.WireEventDirectMessageChatDeleted,
	// same value "DIRECT_MESSAGE_CHAT_DELETED"). The wire contract
	// is unchanged; this constant is no longer referenced anywhere
	// and has been removed.
)

// Device-sync events (Phase 3 offline-recovery + deterministic
// replay). The flow is bidirectional pagination:
//
//   - Client → server: DeviceSyncNext (cursor: lastDeviceEventSeq)
//   - Server → client: DeviceEventBatch (payload: events + nextSeq
//   - hasMore)
//
// The initial DeviceEventBatch is emitted unsolicited as part of the
// IDENTIFY response when the client is behind (DeviceEventStore
// LoadBatch returns rows after the client-supplied
// lastDeviceEventSeq); an up-to-date client gets no batch.
// Subsequent batches are pull-driven by the client via DeviceSyncNext.
// Sync completes when the server returns hasMore=false; at that
// point the dispatcher flushes any realtime events that were
// buffered during the SYNCING window and transitions back to NORMAL.
const (
	// DeviceSyncNext is sent by the client to request the next batch
	// of replay events during a sync window. Payload carries
	// lastDeviceEventSeq — the highest device_seq the client has
	// successfully applied locally. The server reads the next batch
	// from device_events WHERE device_seq > lastDeviceEventSeq.
	//
	// Auth-gated like every other inbound event after IDENTIFY.
	DeviceSyncNext = "DEVICE_SYNC_NEXT"

	// DeviceEventBatch is the server's response carrying one page of
	// replay events. Payload shape: {events: [...], nextSeq: <int64>,
	// hasMore: <bool>}. The events array elements are the SAME wire
	// shapes the client would have received in realtime (each item
	// is the per-event transformer's output, so client routing code
	// processes batched and realtime events identically).
	//
	// hasMore=false signals sync completion; the server's dispatcher
	// flushes the realtime buffer and resumes realtime emit.
	DeviceEventBatch = "DEVICE_EVENT_BATCH"
)

// Device bootstrap-sync events (Bootstrap Sync — Phase 1). A NEW web
// client connecting for the first time initiates a bootstrap against
// the user's primary (mobile) device. Phase 1 is initialization only:
// validate the request, resolve the primary device, and create (or
// reuse, idempotently) the bootstrap session in Redis. No message
// syncing happens yet — that is Phase 2.
const (
	// SyncDeviceRequestBootstrap is sent by a web client to initiate
	// its first-time bootstrap. No inbound payload — identity comes
	// from the authenticated session. Admin devices are rejected
	// (this flow is for normal user devices only). Auth-gated like
	// every inbound event after IDENTIFY.
	SyncDeviceRequestBootstrap = "sync:device:request_bootstrap"

	// SyncDeviceBootstrapStarted is the server's acknowledgement that
	// a bootstrap session was created or reused. Data shape:
	// {sessionId, status, primaryDeviceId, primaryStatus, nextBatchIndex,
	// bootstrapTimeout}. bootstrapTimeout is the env-configured wait
	// window in seconds (default 5).
	SyncDeviceBootstrapStarted = "sync:device:bootstrap:started"

	// SyncDeviceBootstrapRequested notifies the user's ONLINE primary
	// (mobile) device that a web device requested a bootstrap. Emitted
	// server→mobile to the primary device's UserDevice room. Data
	// shape: {sessionId, targetDeviceId (the requesting web device),
	// status, nextBatchIndex, timestamp, scope:{mode, lastMessageCount}}.
	// Skipped silently when the primary device is offline (a later
	// phase handles offline/push).
	SyncDeviceBootstrapRequested = "sync:device:bootstrap:requested"

	// SyncDeviceBootstrapAccepted is sent by the PRIMARY (mobile)
	// device to accept a bootstrap request. Inbound payload:
	// {sessionId, targetDeviceId, chatsCount}. chatsCount is the total
	// number of chats currently available on the mobile client —
	// REQUIRED and a non-negative integer; a missing/negative/non-
	// integer value makes the event invalid and it is silently ignored
	// (no state transition). Server-side state transition
	// pending → in_progress, persisting chatsCount, totalBatches =
	// ceil(chatsCount / chatsBatchSize), and chatsBatchSize.
	// On an AUTHORIZED accept the same event name is also emitted
	// server→web to the requesting device. Outbound data:
	// {sessionId, primaryDeviceId, nextBatchIndex, totalBatches,
	// estimatedDuration}. estimatedDuration is totalBatches multiplied
	// by the env-configured seconds-per-batch (default 1.2), capped at
	// BOOTSTRAP_ESTIMATED_DURATION_MAX (default 10).
	SyncDeviceBootstrapAccepted = "sync:device:bootstrap:accepted"

	// SyncDeviceBootstrapCancelled is emitted when an inbound
	// sync:device:bootstrap:accepted cannot proceed (invalid payload,
	// missing session, unauthorized accept, or infra failure). Data:
	// {sessionId}. Recipients depend on the failure: sender socket
	// only, or sender socket plus the requesting web device.
	SyncDeviceBootstrapCancelled = "sync:device:bootstrap:cancelled"

	// SyncDeviceBootstrapStartTransfer is emitted back to the PRIMARY
	// (mobile) device after it accepts a bootstrap, instructing it to
	// begin the batch transfer. Sent to the accepting socket on every
	// AUTHORIZED accept (including idempotent re-accepts). Data:
	// {sessionId, targetDeviceId, status, nextBatchIndex, totalBatches,
	// chatsBatchSize, scope:{mode, lastMessageCount}}. totalBatches is the
	// session's persisted ceil(chatsCount / chatsBatchSize); chatsBatchSize
	// is the env-configured CHATS_BATCH_SIZE so the client batches chats
	// the same way the server counted.
	SyncDeviceBootstrapStartTransfer = "sync:device:bootstrap:start_transfer"

	// SyncDeviceBootstrapBatch is sent by the PRIMARY (mobile) device
	// during transfer, carrying ONE ordered batch of conversations.
	// Payload: {sessionId, targetDeviceId, batchIndex,
	// conversations:[{conversationId, receiverUserId,
	// receiverDisplayName?, folder? (standard base64 ciphertext),
	// receiverUnreadMessage,
	// messages:[{messageId, messageType, replyToMessageId (optional),
	// isForward, ciphertext, timestamp}]}]}. targetDeviceId is the
	// bootstrapping WEB device — it IS the session's Redis key, and must
	// match session.deviceId. The server validates (session exists +
	// status in_progress, caller's deviceId == primaryDeviceId,
	// targetDeviceId == session.deviceId, batchIndex == nextBatchIndex,
	// conversations.length <= chatsBatchSize, nested shape), PERSISTS the
	// batch to sync:device:bootstrap:batches:{sessionId}:{batchIndex} with
	// a 2h TTL BEFORE relaying, then ATOMICALLY sets lastDeliveredBatch
	// (= batchIndex) and advances nextBatchIndex — EXCEPT on the LAST batch
	// (1-based: batchIndex == totalBatches), where nextBatchIndex is NOT
	// advanced past totalBatches (no next batch exists). IDEMPOTENT: a
	// duplicate (batchIndex <= lastDeliveredBatch — already processed) is a
	// full NO-OP — the stored batch key is NOT overwritten, NO session field
	// changes, and NOTHING is re-emitted to web — yet the SAME
	// sync:device:bootstrap:batch:ack is re-sent to the mobile so it can
	// continue safely. Race-safe under concurrent identical sends via the
	// atomic compare-and-set on the session write. Client-fault validation
	// failures surface as sync:error{code:INVALID_PAYLOAD}.
	SyncDeviceBootstrapBatch = "sync:device:bootstrap:batch"

	// SyncDeviceBootstrapBatchAck is emitted after a successfully applied
	// (or duplicate) batch. Server→SENDER (mobile) ack includes
	// nextBatchIndex + targetDeviceId. Server→WEB notify uses the same
	// event name with {sessionId, batchIndex, isLastBatch} and does NOT
	// carry conversations (those stay persisted server-side).
	SyncDeviceBootstrapBatchAck = "sync:device:bootstrap:batch:ack"

	// SyncDeviceBootstrapSessionInfo is a READ-ONLY query (one wire name for
	// the inbound request and the server's reply to the same socket). Inbound
	// payload: {deviceId}. The server validates deviceId, confirms the
	// device's bootstrap session exists, the requesting user's userId equals
	// the session's userId, and — for NON-admins — the session's deviceId
	// equals the requester's own deviceId (admins are exempt from the device
	// match). On success it echoes {sessionId, primaryDeviceId, nextBatchIndex,
	// totalBatches, chatsBatchSize, targetDeviceId (= input deviceId),
	// status}. No state is mutated.
	// Client-fault failures surface as sync:error{code:INVALID_PAYLOAD}.
	SyncDeviceBootstrapSessionInfo = "sync:device:bootstrap:session:info"

	// SyncDeviceBootstrapGetConversions is a READ-ONLY query from a
	// non-admin (web) device: fetch one persisted batch's conversations
	// by {sessionId, batchIndex}. The bootstrap session must exist and
	// be in_progress. Reply is SyncDeviceBootstrapGetConversionsAck.
	SyncDeviceBootstrapGetConversions = "sync:device:bootstrap:get:conversions"

	// SyncDeviceBootstrapGetConversionsAck is the server→socket reply
	// to get:conversions. Data: {sessionId, batchIndex, conversations}.
	SyncDeviceBootstrapGetConversionsAck = "sync:device:bootstrap:get:conversions:ack"

	// SyncDeviceBootstrapCompleted is sent by the WEB device when
	// bootstrap transfer is finished. Inbound: {sessionId}. On success
	// the session is marked completed and persisted batch keys are
	// deleted; no ack is emitted.
	SyncDeviceBootstrapCompleted = "sync:device:bootstrap:completed"

	// SyncError is the sync subdomain's client-fault error channel.
	// Carries a typed code (e.g. INVALID_PAYLOAD, ADMIN_NOT_ALLOWED)
	// in the standard {event, status, data} envelope. Server-fault
	// failures (Redis outage, etc.) still surface as the cross-cutting
	// INTERNAL_SERVER_ERROR via WithErrorRecovery — sync:error is for
	// the client's actionable mistakes only.
	SyncError = "sync:error"
)

// Pin-message events. Distinct from PIN_CHAT_SYNC (which syncs
// "this chat is pinned in the chat list" via companion ciphertext).
// directchat:pin:message pins one message inside a direct chat via
// message-state ChatStateService.PinChatMessage, then fans out to
// both participants' live sessions. Wire names follow the colon-
// segmented style of sync:device:bootstrap:session:info.
const (
	// PinChatMessage is the inbound event to pin a message in a
	// direct chat, and the outbound fanout event that notifies both
	// users that the message was pinned. Directionality is the
	// discriminator (client → server for inbound; server → both
	// users' sessions for the fanout). Inbound payload:
	// {chatId, messageId, receiverUserId}. Fanout payload:
	// {chatId, messageId, deviceId} where deviceId is the device
	// that performed the pin. Offline devices recover pin state from
	// IDENTIFY chatStates.pinnedMsgIds.
	PinChatMessage = "directchat:pin:message"

	// PinChatMessageAck acknowledges a successfully-accepted
	// directchat:pin:message to the originating socket. Payload:
	// {chatId, messageId}.
	PinChatMessageAck = "directchat:pin:message:ack"

	// UnpinChatMessage is the structural twin of PinChatMessage —
	// same inbound/fanout shape and flow, calling
	// ChatStateService.UnpinChatMessage. Inbound:
	// {chatId, messageId, receiverUserId}. Fanout:
	// {chatId, messageId, deviceId}.
	UnpinChatMessage = "directchat:unpin:message"

	// UnpinChatMessageAck acknowledges a successfully-accepted
	// directchat:unpin:message to the originating socket. Payload:
	// {chatId, messageId}.
	UnpinChatMessageAck = "directchat:unpin:message:ack"

	// LockChat is the inbound event to lock a chat for the
	// authenticated user via ChatStateService.LockChat. Inbound
	// payload: {chatId}. On success the gateway RouteToUser's
	// LockChatAck to every live session of that user.
	LockChat = "chat:lock"

	// LockChatAck is pushed via RouteToUser after LockChat succeeds
	// (includes the originator). Payload: {chatId, deviceId} where
	// deviceId is the device that performed the lock. Offline
	// devices recover from IDENTIFY chatStates.locked.
	LockChatAck = "chat:lock:ack"

	// UnlockChat is the structural twin of LockChat — same inbound
	// {chatId}, UnlockChat RPC, then RouteToUser UnlockChatAck.
	UnlockChat = "chat:unlock"

	// UnlockChatAck is pushed via RouteToUser after UnlockChat
	// succeeds (includes the originator). Payload: {chatId, deviceId}.
	UnlockChatAck = "chat:unlock:ack"
)

// Chat-pin / archive sync events — SetChatPinned / SetChatArchived
// on message-state-service, then plaintext RouteToUser fan-out.
const (
	// PinChatSync inbound: {chatId, pinned}. Outbound fan-out adds
	// deviceId (the device that changed the flag). Offline recovery
	// is IDENTIFY chatStates.pinned.
	PinChatSync = "PIN_CHAT_SYNC"

	// ArchiveChatSync inbound: {chatId, archived}. Outbound fan-out
	// adds deviceId. Structural twin of PinChatSync.
	ArchiveChatSync = "ARCHIVE_CHAT_SYNC"

	// ChatFolderSync — encrypted chat-folder snapshot to companion
	// devices. Top-level [{deviceId, ciphertext}] (1..2). Gateway
	// never decrypts. Persist one DeviceEventStore AppendBatch
	// (event_type chat:folder:sync, no idempotency keys), ack {},
	// then emit with store-assigned seqs. Originating device
	// excluded.
	ChatFolderSync    = "chat:folder:sync"
	ChatFolderSyncAck = "chat:folder:sync:ack"

	// ChatLockState — encrypted chat-lock state to companion
	// devices. Top-level [{deviceId, ciphertext}] (1..2). Mobile
	// only (user.mobile); web → ACCESS_DENIED. Persist one
	// DeviceEventStore AppendBatch (event_type
	// chat:lock:state:sync, no idempotency keys), ack {} as
	// ChatLockStateAck, then emit ChatLockStateSync with
	// store-assigned seqs. Originating device excluded.
	ChatLockState     = "chat:lock:state"
	ChatLockStateAck  = "chat:lock:state:ack"
	ChatLockStateSync = "chat:lock:state:sync"
)

// Chat-typing events.
const (
	// ChatTypingStart is sent by the client when the user starts
	// typing in a chat. The gateway fans the event out to every other
	// active user's personal room in a single batch broadcast.
	// Fire-and-forget — no ACK is emitted to the sender.
	ChatTypingStart = "CHAT_TYPING_START"

	// ChatTypingEnd is the symmetric counterpart of ChatTypingStart:
	// the client emits it when the user stops typing (explicitly,
	// not via inactivity timeout — that's a client concern). Same
	// fan-out path, same broadcast strategy, no messageType field.
	ChatTypingEnd = "CHAT_TYPING_END"
)

// Presence events.
const (
	// UserPresenceUpdate carries a privacy-gated presence view for a
	// target user. Inbound and outbound names are identical (matches
	// the cross-platform contract): the client emits the event with a
	// userId, and the server replies with the same event name + the
	// resolved view.
	UserPresenceUpdate = "user:presence:update"

	// UserPresenceContacts is the batch sibling of UserPresenceUpdate:
	// the client emits a list of userIds (≤20, UUIDv7), and the server
	// replies on UserPresenceContactsAck with a privacy-gated presence
	// view for each id.
	UserPresenceContacts = "user:presence:contacts"

	// UserPresenceContactsAck is the server → client acknowledgement
	// for UserPresenceContacts. Carries the batch of resolved presence
	// views in inbound userIds order.
	UserPresenceContactsAck = "user:presence:contacts:ack"

	// PresenceUpdate is the SERVER-PUSHED presence broadcast emitted
	// by the user-presence Kafka consumer. Fans out to every user
	// who currently shares an active chat with the presence-changed
	// user — each peer's personal room receives one frame with
	// {userId, status, lastSeenAt}.
	//
	// DISTINCT WIRE NAME from UserPresenceUpdate above
	// (PRESENCE_UPDATE vs user:presence:update) — distinct flows,
	// distinct concerns:
	//
	//   - UserPresenceUpdate: client-initiated point-query
	//     ("give me user X's current presence with privacy gating").
	//   - UserPresenceContacts: client-initiated batch query
	//     ("give me presence for these contact userIds").
	//   - PresenceUpdate: server-pushed broadcast on state change
	//     ("user X just went online/offline; everyone who was
	//     chatting with them gets notified").
	//
	// Sent server → client only. Recipients are determined server-
	// side from the ActiveChatSession registry (the user-chats
	// inverse-lookup SET); no client subscribes/unsubscribes for
	// this stream.
	PresenceUpdate = "PRESENCE_UPDATE"
)

// User-device events. Read-only window into the per-user device HASH
// cache (user:{userID}:devices, populated by the signal-keys-service).
const (
	// GetMyDevices is the client → server request asking for the
	// connected user's OTHER device IDs (excluding the requesting
	// device). No input payload — userId / deviceId come from the
	// authenticated session via SocketSessionStore.
	GetMyDevices = "GET_MY_DEVICES"

	// GetMyDevicesAck is the server → client acknowledgement.
	// Data shape: {"devices": [...string]}. Device IDs only — no
	// metadata. Empty array on cache miss + gRPC failure or zero-
	// device user (NEVER an error event for those cases).
	GetMyDevicesAck = "GET_MY_DEVICES_ACK"

	// GetMyFullDevices is the ADMIN-ONLY client → server request
	// asking for the connected user's OTHER devices with FULL
	// metadata objects (not just IDs). Same auth+session contract
	// as GetMyDevices, plus a role check: the requesting session
	// must carry the "admin" role. Non-admin requests are denied
	// with the standard ACCESS_DENIED envelope (data is {}; no
	// "admin required" detail leaked).
	GetMyFullDevices = "GET_MY_FULL_DEVICES"

	// GetMyFullDevicesAck is the server → client acknowledgement.
	// Data shape: {"devices": [...UserDeviceInfo]} — each entry
	// carries deviceId + HASH metadata (including nullable location
	// {country, city}) + lastActivity (Unix millis or null). Empty
	// array on cache miss + gRPC failure or zero-device user.
	// Current device excluded.
	GetMyFullDevicesAck = "GET_MY_FULL_DEVICES_ACK"

	// GetUserDevices is the client → server request asking for
	// ANOTHER user's device IDs (companion-list of the target
	// userId). Sibling of GetMyDevices, three structural
	// differences:
	//
	//   - Inbound payload {userId} carries the TARGET (not the
	//     requesting user — the requesting identity comes from
	//     the authenticated session, same as every other event).
	//   - Returns ALL of the target's devices; no current-device
	//     exclusion (that's a GetMyDevices-only concern).
	//   - Self-lookup is rejected with BAD_REQUEST: clients
	//     fetching their own devices use GetMyDevices.
	//
	// Authorization beyond self-lookup-rejection is intentionally
	// NOT enforced today — any authenticated socket may query any
	// other user's device IDs. Tightening that (contacts-only,
	// shared-chat-only, …) is a follow-up phase.
	GetUserDevices = "GET_USER_DEVICES"

	// GetUserDevicesAck is the server → client acknowledgement.
	// Data shape: {"devices": [...string]}. ALL device IDs of the
	// target user (no exclusion). Empty array on cache miss +
	// gRPC failure or zero-device target (NEVER an error event
	// for those cases; the response distinguishes "no devices"
	// only by the array length).
	GetUserDevicesAck = "GET_USER_DEVICES_ACK"
)

// Session-lifecycle events (server-pushed from Kafka).
const (
	// SessionLogout instructs one or more SPECIFIC devices of a
	// user to log out. Originates from signal-keys.events actions
	// user.device.removed / user.deleted; the gateway persists one
	// row per targeted device in a single DeviceEventStore
	// AppendBatch (event_type SESSION_LOGOUT, payload {}, no
	// idempotency key) and only then emits with the store-assigned
	// seqs. Offline devices receive it on IDENTIFY replay.
	//
	// Wire-shape data is {deviceEventSeq}; the event is a TRIGGER —
	// the client decides what to do (clear local state, navigate to
	// login, etc.). The producer is trusted to send valid device
	// IDs; the gateway does not verify session existence.
	//
	// Multi-device fanout target: one (userId, deviceId) per listed
	// device (NOT every session of the user — that would log
	// EVERY session out instead of the specifically requested set).
	SessionLogout = "SESSION_LOGOUT"
)

// User-device lifecycle events (server-pushed from Kafka).
const (
	// UserUpdateDevices is an EPHEMERAL realtime nudge when the
	// user's registered device list has changed (a device was
	// added, renamed, or removed). Delivered to every live session
	// of that user AND to presence subscribers watching them.
	//
	// Wire-shape data is {userId} — the owner whose devices
	// changed (from Kafka), so a subscriber can tell which
	// contact to refresh. The device-list delta itself is
	// intentionally NOT carried; receivers follow up with
	// GET_MY_DEVICES / GET_USER_DEVICES.
	//
	// Out-of-band advisory: NOT a device-event substrate event.
	// No device_seq, no durable DeviceEventStore persistence, no replay. Offline
	// sessions miss the nudge and refresh naturally on next
	// reconnect.
	UserUpdateDevices = "user:update:devices"
)

// Device key-bundle events (server-pushed from Kafka).
const (
	// DeviceOPKLow is an EPHEMERAL realtime nudge to a specific
	// device when its one-time-prekey inventory is low — the
	// device should upload a fresh batch of OPKs to the
	// signal-keys-service.
	//
	// Wire-shape data is the minimal trigger {"remaining": "LOW"};
	// the actual count is intentionally not carried (it's a nudge,
	// not a data transfer).
	//
	// Out-of-band advisory: NOT a device-event substrate event.
	// No device_seq, no durable DeviceEventStore persistence, no replay. If the
	// device is offline at delivery the nudge is dropped; the next
	// consume cycle re-triggers the producer. Fan-out target is
	// the per-device UserDevice room of the affected (userID,
	// deviceID), NEVER the user's all-devices room.
	DeviceOPKLow = "DEVICE_OPK_LOW"
)

// User-sync events (server-pushed from Kafka).
const (
	// UserSyncContacts pushes a freshly-resolved set of contacts to
	// the user's other devices through the device-event substrate
	// (carries deviceEventSeq; replayed to offline devices). Triggered
	// by a message on the user-contacts-updated Kafka topic; emitted
	// server → client only.
	//
	// Persistence: usersynccontacts appends one row per target device
	// in a single DeviceEventStore AppendBatch (event_type
	// user:sync:contacts, no idempotency key, same contacts payload for
	// every row) and only then emits with the store-assigned seqs.
	UserSyncContacts = "user:sync:contacts"
)

// User-blocking events (server-pushed from Kafka).
const (
	// UserBlocked fires when someone has blocked the receiving user.
	// Server → client only; data carries blockedId / blockerId so the
	// receiver's UI can render the new state.
	UserBlocked = "USER_BLOCKED"

	// UserUnblocked is the mirror of UserBlocked. Server → client
	// only; data adds an optional unblockedAt timestamp.
	UserUnblocked = "USER_UNBLOCKED"
)

// User account-settings events (server-pushed from Kafka).
const (
	// UserUpdateProfile fires on user.display_name.updated /
	// user.bio.updated actions of the user-account.events topic.
	// Self-targeted: the owner's other devices receive it via
	// RouteToDevice (origin device excluded).
	UserUpdateProfile = "user:update:profile"

	// UserUpdateProfilePicture fires on a UserProfilePictureUpdated
	// action. Fan-out to every contact of the owner — the payload
	// carries the OWNER's userId so each contact's client knows
	// whose avatar to refresh.
	UserUpdateProfilePicture = "user:update:profile:picture"
)

// Group-state events (server-pushed from Kafka TopicGroupEvents).
const (
	// GroupStateChanged is the shared socket event for every group
	// management Kafka action (group.created, group.member_added, …).
	// Wire-shape data is {action, data}: action is the Kafka
	// discriminator; data is that action's payload, forwarded as
	// received. Fan-out target is every listed member's personal
	// room (RouteToUsers).
	//
	// One event name so the client registers a single listener and
	// switches on action — a new Kafka variant does not require a
	// new socket event name.
	GroupStateChanged = "group:state:changed"
)

// Group-messaging events (group-messaging-service).
// Wire names follow the colon style of user:update:profile:picture /
// group:state:changed / call:notfound — not SCREAMING_SNAKE.
const (
	// GroupJoin is the client → server "open this group" signal —
	// group counterpart of CHAT_JOIN. Input {groupId}. After ack,
	// async SubscribeGroup; roster / online-count land later.
	GroupJoin = "group:chat:join"

	// GroupJoinAck is the server → originating-socket-only
	// acknowledgement. Data today: {"groupId"}.
	GroupJoinAck = "group:chat:join:ack"

	// GroupLeave is the client → server "close this group" signal —
	// group counterpart of CHAT_LEAVE / symmetric of GroupJoin.
	// Input {groupId}. No leave ack; when last-seen is open,
	// async UnsubscribeGroup.
	GroupLeave = "group:chat:leave"

	// GetGroupFence is the client → server member read of the GMS
	// roster fence (epoch + participant hash + device hash + active
	// userIds) so the client can build the next send. It is not the
	// device list. Read-only: the session device must already be
	// registered. Identity comes from the session; GMS enforces
	// membership via user_id in the gRPC body.
	GetGroupFence = "group:fence"

	// GetGroupFenceAck is the server → originating-socket-only
	// acknowledgement. Data shape:
	// {"groupId","epoch","participantHash"(lowercase hex),
	// "deviceHash"(lowercase hex),"userIds"}.
	GetGroupFenceAck = "group:fence:ack"

	// GroupNotFound is the enumeration-safe miss (unknown group OR
	// caller not an active member OR GMS has no group_state).
	// Status on the envelope is success, data {groupId}, same
	// pattern as call:notfound. It is NOT event.NotFound
	// (NOT_FOUND means "unknown socket event"). Shared by fence,
	// send, put-keys, get-devices, and edit.
	// group:delete:message does not emit it.
	GroupNotFound = "group:notfound"

	// GroupMessageNotFound is a missing / non-body group message
	// (GMS item error). Status on the envelope is success,
	// data {groupId, targetMessageIds}. It is NOT group:notfound
	// (that means no group_state / not a member) and NOT event.NotFound
	// (unknown socket event). Emitted by group:delete:message when
	// any target was not deleted, and by group:edit:message when the
	// original body is unknown (one-element targetMessageIds).
	GroupMessageNotFound = "group:message:notfound"

	// SendGroupMessage is the client → server persist of one group
	// ciphertext (+ optional SKDMs) into GMS. Optional messageType:
	// 0/1 body, 4 status (2/3 rejected — use delete/edit). Live
	// delivery to the accepted roster is group:receive:message
	// (handler RouteToUsers).
	SendGroupMessage = "group:send:message"

	// SendGroupMessageAck is the server → originating-socket-only
	// acknowledgement. Data:
	// {"groupId","messageId","clientMessageId","sentAtMs","epoch","userIds"}.
	// userIds is the GMS roster that accepted the write; empty on
	// replay. Live member delivery is group:receive:message, not this ack.
	SendGroupMessageAck = "group:send:message:ack"

	// GroupReceiveMessage is the server → every live session of the
	// GMS roster that accepted a send, edit, or all-success delete
	// (including the sender). Same `message` envelope as other
	// outbound frames. Data carries the timeline row fields plus
	// groupId (messageType 1 body, 2 delete, 3 edit, or 4 status).
	// Delete emits one frame per ok item. Clients dedupe on
	// messageId (the calling socket also got the write ack). Offline
	// sessions are not replayed here. Not an inbound event.
	GroupReceiveMessage = "group:receive:message"

	// GroupFenceMismatch is the server → originating-socket reply when
	// GMS rejects a write because the client's fence is stale, the
	// participant hash does not match, or the group is gone. Status
	// is success. Data is the current fence (hex participantHash +
	// hex deviceHash + userIds + epoch) plus clientMessageId. Client
	// must replace its cached fence including deviceHash; gone is
	// empty userIds, not an empty device hash. It must not treat this
	// as group:notfound.
	GroupFenceMismatch = "group:fence:mismatch"

	// GetSenderKeys is the client → server batch of point lookups for
	// SKDM rows stored under the session device. Hits only; a miss is
	// omitted, not group:notfound.
	GetSenderKeys = "group:keys:get"

	// GetSenderKeysAck is the server → originating-socket-only
	// acknowledgement. Data: {"keys":[{groupId,senderDeviceId,epoch,
	// senderUserId,skdm(base64)}]}. keys is never null.
	GetSenderKeysAck = "group:keys:get:ack"

	// PutSenderKeys is the client → server upsert of SKDM rows
	// without a chat message. Fence-gated like send. Originating
	// socket only; recipients are not pushed.
	PutSenderKeys = "group:keys:put"

	// PutSenderKeysAck is the server → originating-socket-only
	// acknowledgement. Data: {"groupId","epoch","written"}.
	PutSenderKeysAck = "group:keys:put:ack"

	// GetGroupDevices is the client → server member read of
	// group_devices. Cheap invalidation stays on deviceHash (fence
	// ack). This event returns the list. Identity from the session.
	// Any active member (web and mobile).
	GetGroupDevices = "group:devices:get"

	// GetGroupDevicesAck is the server → originating-socket-only
	// acknowledgement. Data:
	// {"groupId","devices":[{"userId","deviceId"}],"deviceHash"(hex)}.
	// devices is never null.
	GetGroupDevicesAck = "group:devices:get:ack"

	// GroupMembersOnline is the server → originating-socket-only
	// snapshot of how many other members are online (emitted after
	// group:chat:join when onlineCount > 0). Data:
	// {"groupId","onlineCount"}. onlineCount excludes the requester;
	// a zero count is not emitted.
	GroupMembersOnline = "group:members:online"

	// GroupPresenceUpdate is the server → group-presence-subscribers
	// push when a member's connection state changes. Distinct from
	// GroupMembersOnline (join snapshot). Clients adjust the online
	// count: ONLINE → +1, OFFLINE → −1.
	// Data: {"groupId","status"} (status = ONLINE|OFFLINE).
	// Delivered via RouteToUsers to users in presence:group:subs:{groupId}.
	GroupPresenceUpdate = "group:presence:update"

	// DeleteGroupMessage is the client → server append of DELETE control
	// rows for 1..30 original group messages (targetMessageIds). No
	// fence. Not-owner for any body → ACCESS_DENIED for the whole batch.
	// Live delivery on all-success is group:receive:message (handler
	// RouteToUsers, one frame per item).
	DeleteGroupMessage = "group:delete:message"

	// DeleteGroupMessageAck is the server → originating-socket-only
	// acknowledgement. Data: {"groupId","targetMessageIds","userIds"}.
	// Emitted only when every target was deleted. userIds empty on
	// all-replay. A miss is group:message:notfound, not this ack.
	// Live member delivery is group:receive:message, not this ack.
	DeleteGroupMessageAck = "group:delete:message:ack"

	// HideGroupMessages is delete-for-me: persist hide rows for 1..15
	// ids for the session user. No fence. No owner check. Multi-device
	// sync via RouteToUser (handler); other members are not pushed.
	HideGroupMessages = "group:delete:message:me"

	// HideGroupMessagesAck is the server → every live session of the
	// session user (including the originator). Data:
	// {"groupId","targetMessageIds","deviceId"}. deviceId is the
	// submitting device so other devices can apply the hide.
	HideGroupMessagesAck = "group:delete:message:me:ack"

	// EditGroupMessage is the client → server append of one EDIT control
	// row for an original group body. Fence-gated like send. Not-owner →
	// ACCESS_DENIED. Live delivery to the accepted roster is
	// group:receive:message (handler RouteToUsers).
	EditGroupMessage = "group:edit:message"

	// EditGroupMessageAck is the server → originating-socket-only
	// acknowledgement. Data:
	// {"groupId","messageId","clientMessageId","sentAtMs","epoch","targetMessageId","userIds"}.
	// userIds is the GMS roster that accepted the write; empty on
	// replay. Live member delivery is group:receive:message, not this ack.
	EditGroupMessageAck = "group:edit:message:ack"

	// ClearGroupMessages is clear-chat-for-me: persist a personal
	// watermark for the session user in one group. No fence. No owner
	// check. Multi-device sync via RouteToUser (handler); other
	// members are not pushed.
	ClearGroupMessages = "group:clear:chat"

	// ClearGroupMessagesAck is the server → every live session of the
	// session user (including the originator). Data:
	// {"groupId","clearedBefore","clearedAtMs","deviceId"}.
	// deviceId is the submitting device so other devices can apply
	// the cut.
	ClearGroupMessagesAck = "group:clear:chat:ack"

	// GroupMessageDelivered is the client → server batch ack of
	// delivered body message ids ({groupId, messageIds}) → GMS
	// AckGroupMessageDelivered. Distinct from
	// GroupMessageDeliveredSync (sender fan-out).
	GroupMessageDelivered = "group:message:delivered"

	// GroupMessageDeliveredAck is the server → originating-socket
	// reply after the client inbound GroupMessageDelivered. Data:
	// {"groupId","items"} where items mirrors the GMS per-id outcome.
	GroupMessageDeliveredAck = "group:message:delivered:ack"

	// GroupMessageDeliveredSync is the server → sender live fan-out when
	// Kafka receipt status is delivered. Data (no deviceEventSeq):
	// {"groupId","messageId","status","expectedRecipientCount","timestamp"}.
	// Offline recovery is group:receipts:sync pull.
	GroupMessageDeliveredSync = "group:message:delivered:sync"

	// GroupMessageRead is the client → server batch ack of read body
	// message ids ({groupId, messageIds}) → GMS AckGroupMessageRead.
	// Distinct from GroupMessageReadSync (sender fan-out).
	GroupMessageRead = "group:message:read"

	// GroupMessageReadAck is the server → originating-socket
	// reply after the client inbound GroupMessageRead. Data:
	// {"groupId","items"} where items mirrors the GMS per-id outcome.
	GroupMessageReadAck = "group:message:read:ack"

	// GroupMessageReadSync is the server → sender live fan-out when
	// Kafka receipt status is read. Offline recovery is
	// group:receipts:sync pull (no DES).
	GroupMessageReadSync = "group:message:read:sync"

	// GroupReceiptsSync is the client → server sender receipt pull
	// ({groups:[{groupId,updatedAfterMs}], limit?}) backed by GMS
	// SyncSenderReceiptStatuses. Identity is session userId.
	GroupReceiptsSync = "group:receipts:sync"

	// GroupReceiptsSyncAck is the server → originating-socket reply
	// after GroupReceiptsSync. Data: {items, nextCursors, hasMore}.
	GroupReceiptsSyncAck = "group:receipts:sync:ack"

	// GroupMessageInfo is the client → server sender-only read of
	// who delivered / read one body message. Payload:
	// {groupId, messageId}. Calls GMS GetGroupMessageReceipts;
	// identity is session userId. Originating socket only.
	GroupMessageInfo = "group:message:info"

	// GroupMessageInfoAck is the server → originating-socket reply
	// after GroupMessageInfo. Data:
	// {"groupId","messageId","receipts"} where receipts is never null.
	GroupMessageInfoAck = "group:message:info:ack"

	// GroupSync is the client → server batched group history sync
	// request ({requestId, groups: [{groupId, lastMessageId,
	// historyVersion, epoch}]}) backed by GMS SyncGroups server streaming.
	GroupSync = "group:sync"

	// GroupSyncStarted is the server → originating-socket prelude frame
	// for one group before batches / sender-keys. Data:
	// {"requestId","groupId","historyVersion","resyncRequired","startCursor"}.
	GroupSyncStarted = "group:sync:started"

	// GroupSyncSenderKeys is the server → originating-socket frame
	// carrying SKDM hits for one group during sync. Data:
	// {"requestId","groupId","keys"}. keys is never null.
	GroupSyncSenderKeys = "group:sync:sender-keys"

	// GroupSyncBatch is the server → originating-socket streamed frame
	// carrying one batch of raw timeline records for a single group.
	// Data: {"requestId","groupId","items","nextCursor"}. items is
	// never null.
	GroupSyncBatch = "group:sync:batch"

	// GroupSyncDone is the server → originating-socket terminal frame
	// emitted once the SyncGroups stream finishes cleanly. Data:
	// {"requestId","groups":[{groupId,status,hasMore,nextCursor,
	// resyncRequired,historyVersion}]}. groups is never null.
	GroupSyncDone = "group:sync:done"

	// GroupSyncError is the server → originating-socket error frame
	// emitted on request-level sync failure (rate/concurrency limit,
	// timeout, bad request, internal error). Never emitted after
	// client disconnect. Data: {"requestId","code"}.
	GroupSyncError = "group:sync:error"

	// ListUserActiveGroups is the client → server read of the caller's
	// active, non-deleted group IDs (cache-first on user:groups:{userId},
	// gRPC fallback to GroupInternalService.ListUserActiveGroups).
	// Carries no payload; userId comes from the socket session.
	ListUserActiveGroups = "group:active:list"

	// ListUserActiveGroupsAck is the server → originating-socket reply
	// for ListUserActiveGroups. Data: {"groupIds": [...]}. groupIds is
	// never null.
	ListUserActiveGroupsAck = "group:active:list:ack"
)

// Call-signaling events. CallStart is client-initiated (the entry
// point of the voice/video signaling flow); the other three are
// server-pushed responses. CALL_ANSWER / CALL_REJECT / CALL_END land
// in future phases.
const (
	// CallStart is sent by the caller to initiate a voice/video
	// call. The handler validates the payload, runs the call-permission
	// check (block + callee's calls-privacy setting),
	// generates a callRoomId, persists call state, then emits
	// CallRinging to the caller and CallIncoming to the callee.
	CallStart = "call:start"

	// CallRinging is emitted to the CALLER's socket once the call
	// room is created — confirms the outgoing call is in progress
	// and carries the server-assigned callRoomId.
	CallRinging = "call:ringing"

	// CallRingingAccepted is dual-direction:
	//   - client → server: the callee signals that the ringing UI
	//     has accepted the incoming invite (pre-media accept of the
	//     ring, distinct from CallAccept which starts media). The
	//     handler verifies the sender is the call's callee and the
	//     call is still pending, then emits the server→caller variant.
	//   - server → CALLER's initiating device: notifies the caller
	//     that the callee accepted the ring. Data is { callRoomId }.
	CallRingingAccepted = "call:ringing:accepted"

	// CallIncoming is emitted to each callee device listed in
	// CALL_START's envelopes — announces an inbound call with
	// callRoomId, callerId, callerDeviceId, callerDisplayName,
	// callType, and the per-device ciphertext.
	CallIncoming = "call:incoming"

	// CallIncomingOffline is the replayed form of CallIncoming inside
	// DEVICE_EVENT_BATCH — same data shape, delivered to a callee
	// device that missed the realtime emit.
	CallIncomingOffline = "call:incoming:offline"

	// CallBusy is emitted (server → CALLER's socket) when the callee
	// cannot take the call because they appear occupied. CALL_START
	// uses this when the callee has blocked the caller: no room is
	// created, data is { calleeId }, and the caller must not learn
	// they were blocked. Distinct from CallRejected, which is a real
	// decline of an existing pending room.
	CallBusy = "call:busy"

	// CallNotAllowed is emitted (server → CALLER's socket) when
	// CALL_START is refused by the callee's calls-privacy setting
	// (nobody, or contacts-only and the caller is not in the callee's
	// contacts). No room is created; data is { calleeId }. A block is
	// NOT reported here — that stays hidden behind CallBusy.
	CallNotAllowed = "call:not:allowed"

	// CallRejected is dual-direction:
	//   - server → CALLER: the callee declined an incoming call.
	//     Emitted by the CALL_REJECTED handler to the caller's
	//     initiating device; data carries the callRoomId so the
	//     caller can correlate the live call room.
	//   - client → server: sent BY THE CALLEE to decline an incoming
	//     call. The CALL_REJECTED handler listens for this, verifies
	//     the sender is the call's callee, and emits the server→caller
	//     variant above.
	CallRejected = "call:rejected"

	// CallNotFound is emitted to the SENDER's socket when a call
	// operation references a room that cannot be acted on — EITHER it
	// does not exist (expired/ended/never created) OR the sender is
	// not a party authorised for the operation. The two cases collapse
	// to this single event with identical { callRoomId } data so call
	// existence / participant identity cannot be probed.
	CallNotFound = "call:notfound"

	// CallAccept is sent BY THE CALLEE (client → server) to accept an
	// incoming call. The handler verifies the sender is the call's
	// callee, fetches TURN credentials, marks the call active, and
	// emits CallAccepted to both parties.
	CallAccept = "call:accept"

	// CallAccepted is emitted (server → client) with identical data to
	// BOTH the original caller's initiating device and the accepting
	// callee socket: { callRoomId, config: { urls, credential } }. The
	// TURN config goes ONLY to these two targets (call-scoped secret) —
	// never to the callee's other, non-accepting devices.
	CallAccepted = "call:accepted"

	// CallAlreadyAccepted is emitted (server → the socket that sent
	// CALL_ACCEPT) on a DIRECT call when another of the callee's
	// devices has already accepted. The sender must close incoming UI
	// and must not enter the call. Payload is { callRoomId }. Group
	// calls never emit this.
	CallAlreadyAccepted = "call:already:accepted"

	// CallAcceptedByAnotherDevice is emitted (server → other ringing
	// callee devices) after a DIRECT call is accepted successfully.
	// Recipients close incoming/ringing UI and must not Accept, Reject,
	// or Cancel — the call is live on another of their devices. Payload
	// is { callRoomId }. Group calls never emit this.
	CallAcceptedByAnotherDevice = "call:accepted:by:another:device"

	// CallAlreadyAcceptedByThisDevice is emitted (server → the sending
	// socket) when that same device retries CALL_ACCEPT on a DIRECT
	// call it already accepted. Payload is { callRoomId }. No call
	// state is changed. Group calls never emit this.
	CallAlreadyAcceptedByThisDevice = "call:already:accepted:by:this:device"

	// CallJoinWithWebRTC is sent (client → server) by a participant
	// (caller OR callee) as a combined join + dual-transport create.
	// The handler CreateRoom's first, then CreateWebRtcTransport(send)
	// and CreateWebRtcTransport(recv) concurrently.
	CallJoinWithWebRTC = "call:join:with-webrtc"

	// CallJoinWithWebRTCAck is emitted (server → the joining socket
	// only) with router RTP capabilities, both transport descriptors,
	// and any producers already in the room (empty array when none).
	CallJoinWithWebRTCAck = "call:join:with-webrtc:ack"

	// CallConnectWebRtc is sent (client → server) as the second WebRTC
	// handshake step: the client returns DTLS parameters for BOTH send
	// and recv transports created earlier. Inbound:
	// {callRoomId, transports:[{transportId, dtlsParameters}, …]}
	// (exactly two transports). The server connects them concurrently.
	CallConnectWebRtc = "call:connect:webrtc"

	// CallConnectWebRtcAck is emitted (server → the requesting socket
	// only) with {transports:[{transportId, connected}, …]} — one
	// Connected flag per inbound transport, forwarded verbatim from
	// each ConnectWebRtcTransport result (a false value is passed
	// through, not translated to an error).
	CallConnectWebRtcAck = "call:connect:webrtc:ack"

	// CallRestartIce is sent (client → server) after a short ICE
	// disconnect while the RTCPeerConnection is still alive. The
	// handler RequireCallMember's, then forwards RestartIce to media
	// for that transport. Does not LeaveRoom or create a new transport.
	CallRestartIce = "call:restart:ice"

	// CallRestartIceAck is emitted (server → the requesting socket
	// only) with { success, callRoomId, transportId, iceParameters? }.
	// success=false (transport/peer gone) is forwarded, not translated
	// to an error — the client then runs the full reconnect path.
	CallRestartIceAck = "call:restart:ice:ack"

	// CallProduce is sent (client → server) by a participant to publish
	// a media stream (audio or video) via the media service.
	CallProduce = "call:produce"

	// CallProduceAck is emitted (server → the producing socket only)
	// with { producerId } — the id the publisher needs to manage its
	// producer later.
	CallProduceAck = "call:produce:ack"

	// CallNewProducer is broadcast (server → the call room, EXCLUDING
	// the producer's socket) with { producerId, kind } so the other
	// participants can CALL_CONSUME the new stream. Fan-out is
	// directed routing to other call members (not a Socket.IO room).
	CallNewProducer = "call:new:producer"

	// CallConsume is sent (client → server) by a participant to
	// subscribe to another participant's producer (inverse of
	// CALL_PRODUCE).
	CallConsume = "call:consume"

	// CallConsumeAck is emitted (server → the requesting socket only —
	// no room broadcast, consume is per-consumer) with the media
	// service's Consume response { id, producerId, kind, rtpParameters }
	// so the client can construct its mediasoup consumer.
	CallConsumeAck = "call:consume:ack"

	// CallSetPreferredLayers is sent (client → server) by a participant
	// that already holds a mediasoup consumer id (from CallConsumeAck)
	// to cap/set preferred spatial (and optional temporal) layer. The
	// gateway is a thin forwarder to MediaService.SetConsumerPreferredLayers.
	CallSetPreferredLayers = "call:set:preferred:layers"

	// CallSetPreferredLayersAck is emitted (server → the requesting
	// socket only — no room broadcast) with { success, spatialLayer,
	// temporalLayer } echoing the media-service response.
	CallSetPreferredLayersAck = "call:set:preferred:layers:ack"

	// CallGetProducers is sent (client → server) to poll the producers
	// already published in the call room — used mainly by mid-call
	// joiners who missed the live CALL_NEW_PRODUCER broadcasts. (Polling
	// is a known anti-pattern; a future server-streaming push of
	// producer-added/closed events will replace it.)
	CallGetProducers = "call:get:producers"

	// CallGetProducersAck is emitted (server → the requesting socket
	// only) with { producers: [...] }. An empty list is a valid success
	// (no one has produced yet).
	CallGetProducersAck = "call:get:producers:ack"

	// CallMuteToggle is sent (client → server) to mute OR unmute a
	// producer in one event. Inbound: {producerId, callRoomId, muted,
	// kind?}. kind is optional (audio | video); omitted/empty defaults
	// to audio. muted=true → MuteProducer + CallMuted fan-out;
	// muted=false → UnmuteProducer + CallUnmuted fan-out. The
	// requesting socket receives CallMuteToggleAck { callRoomId, muted }.
	CallMuteToggle = "call:mute:toggle"

	// CallMuteToggleAck is emitted (server → the requesting socket
	// only) with { callRoomId, muted } after a successful mute or
	// unmute RPC, so the sender can confirm the operation completed.
	CallMuteToggleAck = "call:mute:toggle:ack"

	// CallMuted is emitted (server → every OTHER call member device,
	// the requesting device excluded) with { callRoomId, deviceId,
	// kind } after a successful CallMuteToggle with muted=true, so
	// the remaining participants can refresh the matching audio/video
	// UI. deviceId is the peer who toggled.
	CallMuted = "call:muted"

	// CallUnmuted is emitted (server → every OTHER call member device,
	// the requesting device excluded) with { callRoomId, deviceId,
	// kind } after a successful CallMuteToggle with muted=false — the
	// mirror of CallMuted.
	CallUnmuted = "call:unmuted"

	// CallPeerConnectionQuality is emitted (server → every OTHER call
	// member device) when the media service reports a video uplink
	// quality change on NATS (producer.quality.degraded / recovered).
	// Outbound-only; no inbound equivalent. Data:
	// { callRoomId, deviceId, status } where status is "poor" | "good".
	// Envelope status is always "success".
	CallPeerConnectionQuality = "call:peer:connection:quality"

	// CallReconnected is sent (client → server) by a participant whose
	// media/signaling path recovered mid-call. The handler verifies the
	// call still exists and is accept-able (pending|inprogress), then
	// fans out the same event name with { callRoomId } to every other
	// call member (sender's device excluded).
	CallReconnected = "call:reconnected"

	// CallLeaved is sent (client → server) by a participant leaving the
	// call. (Spelled "leaved" per the wire spec, not "left".) For a
	// DIRECT call the leave ends the call for both parties; for a GROUP
	// call only the leaver leaves and the call continues.
	CallLeaved = "call:leaved"

	// CallEnded is broadcast (server → the WHOLE call room, INCLUDING
	// the leaver) with { callRoomId, userId } on a successful leave. The
	// leaver's client needs it to tear down its own call UI, so — unlike
	// CALL_NEW_PRODUCER — the sender is NOT excluded.
	CallEnded = "call:ended"

	// CallStatus is sent (client → server) by a party of a call to read
	// the current state of a call room — the typical use is a client
	// that was backgrounded / offline and must decide whether to restore
	// its call UI, keep ringing, or drop the call. Pure read: it touches
	// no media service and mutates nothing.
	CallStatus = "call:status"

	// CallStatusAck is emitted (server → the requesting socket only)
	// with { callType, chatType, status, callerId, calleeId } read from
	// the persisted call record. A missing room, or a requester who is
	// neither the caller nor the callee, yields CALL_NOTFOUND instead —
	// the two cases are indistinguishable on the wire.
	CallStatusAck = "call:status:ack"
)
