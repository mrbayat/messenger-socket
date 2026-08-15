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

	// EditDirectMessageSync is the per-device sync event fanned out to
	// the sender's OTHER devices when the sender edits a message.
	// Distinct from EditDirectMessage so clients route directly
	// instead of comparing senderUserId against their own userId.
	// Companion devices know who they are — the companion wire
	// payload INTENTIONALLY omits senderUserId.
	EditDirectMessageSync = "EDIT_DIRECT_MESSAGE_SYNC"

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
	// SENDER's personal room (user:room:{senderUserId}) on the
	// first DIRECT_MESSAGE_DELIVERED_ACK from any of the receiver's
	// devices. Carries which receiver-userId / receiver-deviceId
	// acked so the sender's UI can render "✓✓ delivered" with
	// per-device granularity if it cares.
	//
	// Idempotency: only the FIRST device of a given user to ack
	// triggers this broadcast (gated by MessageAckTracker.MarkFirst).
	// Subsequent acks from the same user's other devices get the
	// local echo but do NOT re-broadcast.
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
	// same idempotency primitive, different AckType (AckTypeSeen).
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

	// DirectMessageDeleteForMeSync is sent by the originating device
	// when the user deletes messages "for me" on that device. The
	// payload carries per-device-encrypted tombstone ciphertexts for
	// the user's companion devices; the gateway fans each ciphertext
	// out to its target device room (excluding the originating
	// device) so every device's UI reflects the deletion.
	//
	// Pure socket-side fanout: no DB writes, no Kafka.
	// The actual DB delete is handled by the REST DeleteMessages
	// endpoint; this event only synchronises the UI across the
	// user's OWN devices.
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
	// Pure socket-side fanout: no DB writes, no Kafka.
	// The durable delete is owned by the REST DeleteMessages
	// endpoint; this event only synchronises the realtime UI across
	// every affected device.
	//
	// Dual-user variant of DirectMessageDeleteForMeSync: same
	// fanout mechanics, two-user routing via IsSenderCompanion.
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
	// Pure socket-side fanout: no DB writes, no Kafka.
	// The durable clear-chat operation is owned by a separate REST
	// endpoint; this event only synchronises the realtime UI across
	// the originating user's other devices.
	//
	// Companion-only variant — mirrors DirectMessageDeleteForMeSync
	// in fanout mechanics; ciphertext-only payload.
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
	// Pure socket-side fanout: no DB writes, no Kafka.
	// The durable chat-delete operation is owned by a separate REST
	// endpoint; this event only synchronises the realtime UI across
	// the originating user's other devices.
	//
	// Companion-only variant — mirrors DirectMessageClearSync's
	// fanout mechanics, just for a different chat-level action.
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
// IDENTIFY response when the substrate detects the client is behind
// (server's currentDeviceSeq > client-supplied lastDeviceEventSeq).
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
	// {sessionId, status, primaryStatus, nextBatchIndex}.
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
	// device to accept a bootstrap request. Payload: {sessionId,
	// targetDeviceId, chatsCount}. chatsCount is the total number of
	// chats currently available on the mobile client — REQUIRED and a
	// non-negative integer; a missing/negative/non-integer value makes
	// the event invalid and it is silently ignored (no state
	// transition). Server-side state transition only
	// (pending → in_progress), persisting THREE values onto the Redis
	// session: chatsCount, the derived totalBatches =
	// ceil(chatsCount / chatsBatchSize), and chatsBatchSize itself
	// (the env-configured CHATS_BATCH_SIZE, default 5). Fully SILENT —
	// no ack/error is emitted to any client. Idempotent: repeated
	// accepts after the first transition are no-ops.
	SyncDeviceBootstrapAccepted = "sync:device:bootstrap:accepted"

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

	// SyncDeviceBootstrapData is the server→WEB relay of one persisted
	// batch. Data: {sessionId, batchIndex, isLastBatch, conversations}.
	// Indexing is 1-based (nextBatchIndex defaults to 1), so isLastBatch is
	// batchIndex == totalBatches (totalBatches is the session's persisted
	// ceil(chatsCount / chatsBatchSize)). Emitted to
	// the targetDeviceId web device's UserDevice room. Retry-safe: a
	// redelivered batchIndex carries identical content keyed by index, so
	// downstream de-dupes by (sessionId, batchIndex).
	SyncDeviceBootstrapData = "sync:device:bootstrap:data"

	// SyncDeviceBootstrapBatchAck is the server→SENDER (mobile) ack emitted
	// to the originating socket AFTER a batch has been persisted, the
	// session advanced, and the batch relayed to web — so it truthfully
	// reflects committed state. Data: {sessionId, nextBatchIndex,
	// targetDeviceId, batchIndex, isLastBatch}. batchIndex echoes the index
	// the sender just sent; nextBatchIndex (the session's cursor) tells the
	// sender which batch to send next — on the LAST batch it is NOT advanced
	// past totalBatches (it stays equal to the final index), and isLastBatch
	// = true signals the sender to stop. isLastBatch is the SAME value
	// relayed to web (sync:device:bootstrap:data) for this batchIndex.
	// Retry-safe: re-sending the last batch re-emits the same ack (the
	// persisted nextBatchIndex is unchanged on a duplicate).
	SyncDeviceBootstrapBatchAck = "sync:device:bootstrap:batch:ack"

	// SyncDeviceBootstrapDataAck is sent by the WEB client to acknowledge a
	// relayed batch (sync:device:bootstrap:data), and is ALSO the server's
	// reply to that same socket — one wire name, both directions. Inbound
	// payload: {sessionId, batchIndex}. Phase 1: the server validates the
	// input, confirms the session exists and the socket's deviceId equals the
	// session's deviceId (the web device). If the session is already completed
	// it short-circuits to a finished ack ({…, isLastBatch:true}) with ZERO
	// side effects (idempotent + repeatable); a non-in_progress, non-completed
	// status rejects. On in_progress it requires batchIndex within the 1-based
	// range [1, session.totalBatches] (any violation rejects without mutating
	// state), then records batchIndex
	// in the
	// per-session delivered-set sync:device:bootstrap:data:acked:{sessionId}
	// (race-safe SADD, 2h TTL), then echoes {sessionId, batchIndex,
	// isLastBatch} back to the sender socket. isLastBatch (Phase 2) is true
	// when the set's cardinality (read AFTER the add) equals the session's
	// totalBatches — i.e. every distinct batch has been acked; false when
	// totalBatches is not positive, and a duplicate ack (which doesn't grow
	// the set) never flips it true prematurely. On the last batch — and ONLY
	// the ack that newly added it (atomic SADD result) — the session status
	// transitions in_progress → completed (atomic, TTL-preserving) before the
	// ack; gating on the newly-added signal makes this fire exactly once and
	// race-safe. IDEMPOTENT: a duplicate batchIndex is NOT an error — it
	// mutates no state, never re-triggers/reverts completed, and still
	// returns the same {sessionId, batchIndex, isLastBatch} ack. Client-fault
	// failures surface as sync:error{code:INVALID_PAYLOAD}.
	SyncDeviceBootstrapDataAck = "sync:device:bootstrap:data:ack"

	// SyncDeviceBootstrapSessionInfo is a READ-ONLY query (one wire name for
	// the inbound request and the server's reply to the same socket). Inbound
	// payload: {deviceId}. The server validates deviceId, confirms the
	// device's bootstrap session exists, the requesting user's userId equals
	// the session's userId, and — for NON-admins — the session's deviceId
	// equals the requester's own deviceId (admins are exempt from the device
	// match). On success it echoes {primaryDeviceId, nextBatchIndex,
	// totalBatches, chatsBatchSize, lastDeliveredBatch, targetDeviceId
	// (= input deviceId), status (the session's status, e.g. in_progress)}
	// back to the requesting socket; for NON-admins it
	// additionally includes ackedBatches — the ascending batch indices in the
	// per-session BootstrapDataAcked set ([] when none). No state is mutated.
	// Client-fault failures surface as sync:error{code:INVALID_PAYLOAD}.
	SyncDeviceBootstrapSessionInfo = "sync:device:bootstrap:session:info"

	// SyncError is the sync subdomain's client-fault error channel.
	// Carries a typed code (e.g. INVALID_PAYLOAD, ADMIN_NOT_ALLOWED)
	// in the standard {event, status, data} envelope. Server-fault
	// failures (Redis outage, etc.) still surface as the cross-cutting
	// INTERNAL_SERVER_ERROR via WithErrorRecovery — sync:error is for
	// the client's actionable mistakes only.
	SyncError = "sync:error"
)

// Chat-pin sync events. Structural twin of the
// DIRECT_MESSAGE_CLEAR_SYNC pair — top-level array DTO,
// companion-only fanout, originating-device excluded, substrate-
// driven device_seq + persistence.
const (
	// PinChatSync is sent by the originating device when the user
	// pins a chat on that device. Payload is a TOP-LEVEL JSON
	// ARRAY of per-device {deviceId, ciphertext} entries — no
	// wrapping object, no chatId at the wire level. The chat
	// being pinned is encoded INSIDE each device's ciphertext
	// (the client decrypts to learn which chat to pin). The
	// gateway routes the ciphertexts; it does not need to know
	// which chat is affected.
	//
	// Pure socket-side fanout (substrate-persisted in Phase 2 for
	// offline replay). The "is this chat pinned right now?" state
	// is owned by a separate read model; this event only syncs
	// the realtime UI across the originating user's other
	// devices. Companion-only — mirrors DirectMessageClearSync's
	// fanout mechanics with a different intent.
	PinChatSync = "PIN_CHAT_SYNC"

	// PinChatSyncAck acknowledges receipt of a PIN_CHAT_SYNC
	// request to the originating socket. Empty payload by spec —
	// data is {}. The originating client already knows what it
	// asked to pin; the ack just confirms the gateway accepted
	// the request.
	PinChatSyncAck = "PIN_CHAT_SYNC_ACK"

	// ArchiveChatSync is the structural twin of PinChatSync — same
	// top-level array DTO, same companion-only fanout via the
	// substrate, same originating-device exclusion, same wire
	// transformer shape. Different semantic intent: pins toggle
	// the chat's pinned state; archives toggle its archived state.
	// The chat being archived is encoded INSIDE each device's
	// ciphertext; the gateway never decrypts.
	ArchiveChatSync = "ARCHIVE_CHAT_SYNC"

	// ArchiveChatSyncAck acknowledges receipt of an
	// ARCHIVE_CHAT_SYNC request. Empty payload by spec — data is
	// {}. Mirrors PinChatSyncAck exactly.
	ArchiveChatSyncAck = "ARCHIVE_CHAT_SYNC_ACK"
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
	// carries deviceId + the 6 metadata fields the signal-keys-
	// service writes into the HASH value. Empty array on cache
	// miss + gRPC failure or zero-device user. Current device
	// excluded.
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
	// SessionLogout is an EPHEMERAL realtime nudge addressed to one
	// or more SPECIFIC devices of a user, instructing each listed
	// session to log out. Originates from the auth / session-
	// management service via the user.sessions.logout_requested
	// Kafka topic; the gateway's consumer emits ONE frame per
	// targeted device to its UserDevice room.
	//
	// Wire-shape data is empty {}; the event is a TRIGGER — the
	// client decides what to do (clear local state, navigate to
	// login, etc.). The producer is trusted to send valid device
	// IDs; the gateway does not verify session existence.
	//
	// Out-of-band advisory: NOT a device-event substrate event.
	// No device_seq, no durable DeviceEventStore persistence, no replay. Offline
	// sessions miss the nudge and SHOULD rediscover the invalidated
	// session on next reconnect via the auth-middleware's per-event
	// session re-validation against Redis.
	//
	// Multi-device fanout target: room.UserDevice(userId, deviceId)
	// per listed device (NOT room.UserPersonal — that would log
	// EVERY session out instead of the specifically requested set).
	SessionLogout = "SESSION_LOGOUT"
)

// User-device lifecycle events (server-pushed from Kafka).
const (
	// UserDevicesChanged is an EPHEMERAL realtime nudge fanned out
	// to every connected session of a user (UserPersonal room) when
	// the user's registered device list has changed (a device was
	// added, renamed, or removed).
	//
	// Wire-shape data is empty {}; the event is a TRIGGER —
	// receivers refresh their device list by calling
	// GET_MY_DEVICES (or similar). The device-list delta itself is
	// intentionally NOT carried (keeps the nudge cheap and
	// authoritative-source-of-truth is the follow-up read).
	//
	// Out-of-band advisory: NOT a device-event substrate event.
	// No device_seq, no durable DeviceEventStore persistence, no replay. Offline
	// sessions miss the nudge and refresh naturally on next
	// reconnect.
	UserDevicesChanged = "USER_DEVICES_CHANGED"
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
	// the receiving user's personal room. Triggered by a message on
	// the user-contacts-updated Kafka topic; emitted server → client
	// only.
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
	// UserUpdateProfile fires on a UserProfileUpdated action of the
	// user-account-settings-updated topic. Self-targeted: only the
	// owner's personal room receives it.
	UserUpdateProfile = "user:update:profile"

	// UserUpdateProfilePicture fires on a UserProfilePictureUpdated
	// action. Fan-out to every contact of the owner — the payload
	// carries the OWNER's userId so each contact's client knows
	// whose avatar to refresh.
	UserUpdateProfilePicture = "user:update:profile:picture"
)

// Call-signaling events. CallStart is client-initiated (the entry
// point of the voice/video signaling flow); the other three are
// server-pushed responses. CALL_ANSWER / CALL_REJECT / CALL_END land
// in future phases.
const (
	// CallStart is sent by the caller to initiate a voice/video
	// call. The handler validates the payload, runs a block check,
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

	// CallRejected is dual-direction:
	//   - server → CALLER: the call cannot proceed / was declined.
	//     Emitted by CALL_START when the callee has blocked the caller
	//     (empty data — block invisibility, no room exists yet), and
	//     by the CALL_REJECTED handler to the caller's personal room
	//     when the callee declines (data carries the callRoomId so the
	//     caller can correlate the live call room).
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
	// BOTH the original caller's personal room and the accepting callee
	// socket: { callRoomId, config: { urls, credential } }. The TURN
	// config goes ONLY to these two targets (call-scoped secret) — never
	// to the callee's other, non-accepting devices.
	CallAccepted = "call:accepted"

	// CallJoin is sent (client → server) by a participant (caller OR
	// callee) to join the media room after accept. The handler ensures
	// the media room exists (CreateRoom gRPC), records the participant,
	// joins the socket to the call's Socket.IO room, and replies with
	// CallJoinAck.
	CallJoin = "call:join"

	// CallJoinAck is emitted (server → the joining socket only) with
	// { callRoomId, routerRtpCapabilities } — the per-device media
	// capabilities the client feeds to mediasoup device.load().
	CallJoinAck = "call:join:ack"

	// CallJoinWithWebRTC is sent (client → server) by a participant
	// (caller OR callee) as a combined join + dual-transport create.
	// Additive: CallJoin and CallCreateWebRtc remain for older clients.
	// The handler CreateRoom's first, then CreateWebRtcTransport(send)
	// and CreateWebRtcTransport(recv) concurrently.
	CallJoinWithWebRTC = "call:join:with-webrtc"

	// CallJoinWithWebRTCAck is emitted (server → the joining socket
	// only) with router RTP capabilities, both transport descriptors,
	// and any producers already in the room (empty array when none).
	CallJoinWithWebRTCAck = "call:join:with-webrtc:ack"

	// CallCreateWebRtc is sent (client → server) by a participant
	// (caller OR callee) to obtain a WebRTC transport (send or recv
	// direction) from the media service.
	CallCreateWebRtc = "call:create:webrtc"

	// CallCreateWebRtcAck is emitted (server → the requesting socket
	// only) with the media service's CreateWebRtcTransport response
	// { id, direction, iceParameters, iceCandidates, dtlsParameters }
	// forwarded verbatim — the client parses the ice/dtls JSON to set
	// up its mediasoup transport.
	CallCreateWebRtcAck = "call:create:webrtc:ack"

	// CallConnectWebRtc is sent (client → server) as the second WebRTC
	// handshake step: the client returns the DTLS parameters it
	// generated for a transport created via CALL_CREATE_WEBRTC.
	CallConnectWebRtc = "call:connect:webrtc"

	// CallConnectWebRtcAck is emitted (server → the requesting socket
	// only) with { connected } — the media service's
	// ConnectWebRtcTransport result forwarded verbatim (a false value
	// is passed through, not translated to an error).
	CallConnectWebRtcAck = "call:connect:webrtc:ack"

	// CallProduce is sent (client → server) by a participant to publish
	// a media stream (audio or video) via the media service.
	CallProduce = "call:produce"

	// CallProduceAck is emitted (server → the producing socket only)
	// with { producerId } — the id the publisher needs to manage its
	// producer later.
	CallProduceAck = "call:produce:ack"

	// CallNewProducer is broadcast (server → the call room, EXCLUDING
	// the producer's socket) with { producerId, kind } so the other
	// participants can CALL_CONSUME the new stream. First broadcast use
	// of the Socket.IO call room joined on CALL_JOIN.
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

	// CallMute is sent (client → server) by a participant to mute a
	// producer in the call. There is no ack to the muting client (it
	// already updated its own UI), so there is intentionally no
	// CallMuteAck constant; on success the other call members are
	// notified with CallMuted. Failures still surface (call:notfound on
	// access failure, INTERNAL_SERVER_ERROR on a media-service failure).
	CallMute = "call:mute"

	// CallMuted is emitted (server → every OTHER call member device,
	// the muting device excluded) with { callRoomId } after a successful
	// CallMute, so the remaining participants can refresh their UI.
	CallMuted = "call:muted"

	// CallUnmute is sent (client → server) by a participant to unmute a
	// producer in the call — the exact mirror of CallMute, differing
	// only in the media RPC it drives (UnmuteProducer). Same contract:
	// no ack to the unmuting client (hence no CallUnmuteAck constant),
	// a CallUnmuted fan-out to the other members on success. Failures
	// still surface (call:notfound on access failure,
	// INTERNAL_SERVER_ERROR on a media-service failure).
	CallUnmute = "call:unmute"

	// CallUnmuted is emitted (server → every OTHER call member device,
	// the unmuting device excluded) with { callRoomId } after a
	// successful CallUnmute — the mirror of CallMuted.
	CallUnmuted = "call:unmuted"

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
