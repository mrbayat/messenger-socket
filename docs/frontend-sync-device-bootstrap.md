# Frontend: Device bootstrap sync (`sync:device:*`)

Implementation spec for **first-time history transfer** from a **primary
mobile** device to a **new web** device. Hand this to web / iOS /
Android.

**Audience.** Frontend / mobile clients.

This document is the client contract for every **device-bootstrap**
socket event. It does **not** cover other `sync:*` flows.

If this file and the server disagree, trust the server:

1. Event names: `internal/domain/event/events.go`
2. Handlers under `internal/interfaces/socketio/handler/syncdevice/`
3. Session rules: `internal/application/service/devicebootstrap`

Related: envelope, auth, and rate-limit basics live in
[`frontend-socket-events.md`](./frontend-socket-events.md).

---

## 1. What this flow is for

A **new web client** has no local chat history. The user's **primary
mobile** already does. Bootstrap copies a **scoped slice** of that
history (recent messages per chat) onto the web device.

- The **web** device starts the session, pulls persisted batches, and
  marks the transfer complete.
- The **mobile** device accepts, splits chats into batches, and uploads
  them.
- The **server** stores each batch. It does **not** forward ciphertext
  to web on the batch event. Web must pull conversations with
  `get:conversions`.

`userId` / the caller's `deviceId` / role always come from the
authenticated socket session (`IDENTIFY`). Never put them on inbound
payloads except where this spec lists a field (`targetDeviceId`,
`deviceId` on session-info).

---

## 2. How the wire works

### Inbound (you → server)

```ts
socket.emit("sync:device:request_bootstrap"); // no payload
socket.emit("sync:device:bootstrap:accepted", payload);
```

Send **one JSON argument** (object). Events with no body may omit it.

You must already be identified. Unidentified sockets are rejected by
auth middleware (no bootstrap-specific error).

### Outbound (server → you)

Frames arrive on the **fixed channel `message`**. Switch on
`envelope.event`:

```json
{
  "event": "sync:device:bootstrap:started",
  "status": "success",
  "data": {}
}
```

```ts
socket.on("message", (envelope) => {
  switch (envelope.event) {
    case "sync:device:bootstrap:started":
      break;
    case "sync:error":
      break;
  }
});
```

Lifecycle notices (`started`, `requested`, `accepted`, `cancelled`,
acks) use `status: "success"` even when they mean “stop the UI”
(`cancelled`).

Client-fault bootstrap errors use a **different** event:

```json
{
  "event": "sync:error",
  "status": "error",
  "data": { "code": "INVALID_PAYLOAD" }
}
```

Treat any `code` that **starts with** `INVALID_PAYLOAD` as invalid
payload (some handlers append a debug suffix).

Infrastructure failures use the cross-cutting
`INTERNAL_SERVER_ERROR` envelope (empty `data`). Retry.

### Dual-direction names

These strings are used **both** as inbound Socket.IO names **and** as
`envelope.event` outbound. They never collide: inbound is the emit
name; outbound is inside `message`.

| Name | Inbound from | Outbound to |
| --- | --- | --- |
| `sync:device:bootstrap:accepted` | mobile | web |
| `sync:device:bootstrap:session:info` | web or mobile | same socket |
| `sync:device:bootstrap:completed` | web | *(no success ACK)* |

### Rate limit (own channel)

```ts
socket.on("rate_limit_exceeded", (body) => {
  // body.event, body.limited_by, body.retry_after (seconds)
});
```

Socket stays connected.

---

## 3. Roles

| Socket role (`IDENTIFY`) | This flow |
| --- | --- |
| `user.web` | **Web / requesting device.** Starts bootstrap, queries session, pulls conversions, completes. |
| `user.mobile` | **Primary / mobile.** Receives `requested`, accepts, uploads batches. Must **not** emit request / get-conversions / completed. |

If a mobile socket emits a web-only event, the server replies
`sync:error` with `ADMIN_NOT_ALLOWED`.

`targetDeviceId` on every payload is the **web** device the history is
for — never the mobile's own id.

---

## 4. Session model (what you will see on the wire)

The server owns `sessionId` (UUIDv7). Clients never invent one; they
echo the value from `started` / `requested`.

| Field | Meaning |
| --- | --- |
| `sessionId` | Server-generated id for this transfer |
| `status` | `pending` → `in_progress` → `completed` |
| `primaryDeviceId` | Mobile that should (or did) accept |
| `primaryStatus` | `online` or `offline` at **start** time |
| `nextBatchIndex` | Next **1-based** index the mobile should send |
| `totalBatches` | `ceil(chatsCount / chatsBatchSize)`; `0` if no chats |
| `chatsBatchSize` | How many conversations per batch (server snapshot) |
| `targetDeviceId` | Web device |

**Idempotency**

- Web may re-emit `request_bootstrap` after reconnect. The same session
  is reused (same `sessionId`, same progress).
- Mobile may re-emit `accepted`. If the session is already
  `in_progress` / `completed`, the server is a no-op and **re-sends**
  `start_transfer` + web `accepted` from current state.
- Mobile may re-send an already-accepted `batchIndex`. The server does
  not overwrite stored conversations; it **re-emits the same**
  `batch:ack` to both sides.

**TTL.** The session lives in Redis and expires. There is no dedicated
“expired” event. If `session:info` returns `INVALID_PAYLOAD`, treat the
session as gone and restart from `request_bootstrap`.

---

## 5. Current server knobs (develop / qa / local)

These are **server-configured**. Read the values from the frames; do
not hard-code them except as UI fallbacks.

| Knob | Current value | Where you see it |
| --- | --- | --- |
| Wait for mobile accept | **35 s** | `bootstrapTimeout` on `started` |
| Messages per chat | **20** | `scope.lastMessageCount` |
| Conversations per batch | **10** | `chatsBatchSize` on `start_transfer` / `session:info` |
| Estimated seconds per batch | **10** | used in `estimatedDuration` |
| Estimated duration cap | **20 s** | `estimatedDuration` never exceeds this |

```
estimatedDuration = min(totalBatches * 10, 20)
```

`scope.mode` is always `"recent_per_chat"` (frozen).

---

## 6. Happy-path sequence

```
Web                         Server                      Mobile
 |-- request_bootstrap ---->|                             |
 |<-- bootstrap:started ----|                             |
 |                          |-- bootstrap:requested ----->|   (only if mobile online)
 |                          |<-- bootstrap:accepted ------|
 |                          |-- start_transfer ---------->|
 |<-- bootstrap:accepted ---|                             |
 |                          |<-- bootstrap:batch ---------|
 |<-- batch:ack (light) ----|-- batch:ack (cursor) ------>|
 |-- get:conversions ------>|                             |
 |<-- get:conversions:ack --|                             |
 |          … repeat until isLastBatch …                  |
 |-- completed ------------>|                             |
```

**Web must pull every needed batch with `get:conversions` before
`completed`.** Completing deletes stored batch blobs. After that,
`get:conversions` fails (`INVALID_PAYLOAD`) because status is no longer
`in_progress`.

If `totalBatches === 0` (mobile accepted with `chatsCount: 0`), skip
batch / get-conversions and emit `completed` immediately after
`accepted`.

---

## 7. Event catalog

| Event | Direction | Who |
| --- | --- | --- |
| `sync:device:request_bootstrap` | inbound | web |
| `sync:device:bootstrap:started` | outbound | web |
| `sync:device:bootstrap:requested` | outbound | mobile (if online) |
| `sync:device:bootstrap:accepted` | inbound | mobile |
| `sync:device:bootstrap:accepted` | outbound | web |
| `sync:device:bootstrap:start_transfer` | outbound | mobile |
| `sync:device:bootstrap:batch` | inbound | mobile |
| `sync:device:bootstrap:batch:ack` | outbound | web **and** mobile (different `data`) |
| `sync:device:bootstrap:get:conversions` | inbound | web |
| `sync:device:bootstrap:get:conversions:ack` | outbound | web |
| `sync:device:bootstrap:session:info` | inbound + outbound | web (own device) or mobile (any of the user's devices) |
| `sync:device:bootstrap:completed` | inbound | web (no success ACK) |
| `sync:device:bootstrap:cancelled` | outbound | see §16 |
| `sync:error` | outbound | originating socket |

---

## 8. Web → `sync:device:request_bootstrap`

**Send:** no payload.

**Who:** `user.web` only.

Mobile role → `sync:error` `ADMIN_NOT_ALLOWED`.

If this web device is not allowed to bootstrap → `sync:error`
`BOOTSTRAP_NOT_ALLOWED`. Handle it (pairing / QR not granted).

Server-side failures → `INTERNAL_SERVER_ERROR`.

### Outbound: `sync:device:bootstrap:started` (web)

```json
{
  "event": "sync:device:bootstrap:started",
  "status": "success",
  "data": {
    "sessionId": "…",
    "status": "pending",
    "primaryDeviceId": "…",
    "primaryStatus": "online",
    "nextBatchIndex": 1,
    "bootstrapTimeout": 35
  }
}
```

| Field | Notes |
| --- | --- |
| `sessionId` | Echo this on every later inbound |
| `status` | Session status (`pending` on first start; reused session may already be further along) |
| `primaryDeviceId` | May be `""` if the user has no known primary yet |
| `primaryStatus` | `online` or `offline` |
| `nextBatchIndex` | Starts at `1` |
| `bootstrapTimeout` | Seconds the **web UI** should wait for mobile accept |

If the mobile is offline, `started` is still sent. The
`requested` notify is **skipped** (no error). Keep the waiting UI until
`bootstrapTimeout`, then show “primary offline / try again”. The
session remains until Redis TTL; a later online mobile can still
accept if the session is `pending`.

---

## 9. Server → mobile: `sync:device:bootstrap:requested`

Emitted only when `primaryDeviceId` is known **and** that device is
online. Routed to the **primary device room**, not the web socket.

```json
{
  "event": "sync:device:bootstrap:requested",
  "status": "success",
  "data": {
    "sessionId": "…",
    "targetDeviceId": "<web device id>",
    "status": "pending",
    "nextBatchIndex": 1,
    "timestamp": 1716553200000,
    "scope": {
      "mode": "recent_per_chat",
      "lastMessageCount": 20
    }
  }
}
```

| Field | Notes |
| --- | --- |
| `targetDeviceId` | The **web** device this sync is for. Use it on `accepted` and every `batch`. |
| `timestamp` | Unix **milliseconds** |
| `scope.mode` | Always `recent_per_chat` |
| `scope.lastMessageCount` | Take up to this many **most recent** messages **per conversation** |

Mobile should prompt the user to allow the transfer, then emit
`accepted`.

---

## 10. Mobile → `sync:device:bootstrap:accepted`

```json
{
  "sessionId": "…",
  "targetDeviceId": "<web device id>",
  "chatsCount": 42
}
```

| Field | Rules |
| --- | --- |
| `sessionId` | Required, UUIDv7, must match the session |
| `targetDeviceId` | Required, the web device from `requested` |
| `chatsCount` | Required integer ≥ 0. `0` is valid (no chats). Missing / `null` / negative / non-integer → cancelled |

The caller's device id is **not** in the payload. The server uses the
authenticated mobile session.

If no primary was known at start (`primaryDeviceId` empty), the
**first** device that successfully accepts **claims** the primary role.

### Outbound to mobile: `sync:device:bootstrap:start_transfer`

```json
{
  "event": "sync:device:bootstrap:start_transfer",
  "status": "success",
  "data": {
    "sessionId": "…",
    "targetDeviceId": "…",
    "status": "in_progress",
    "nextBatchIndex": 1,
    "totalBatches": 5,
    "chatsBatchSize": 10,
    "scope": {
      "mode": "recent_per_chat",
      "lastMessageCount": 20
    }
  }
}
```

**Mobile must:**

1. Sort / slice its chat list into pages of `chatsBatchSize`
   conversations.
2. Send **exactly** `totalBatches` pages, indexes `1 … totalBatches`.
3. Include at most `lastMessageCount` recent messages per chat.
4. Wait for `batch:ack` (mobile shape) before sending the next index,
   using `nextBatchIndex` as the cursor.
5. Stop when `isLastBatch === true`, or when `totalBatches === 0`
   (send nothing).

`totalBatches = ceil(chatsCount / chatsBatchSize)`. An exact multiple
has no trailing empty page. `chatsCount === 0` → `totalBatches === 0`.

### Outbound to web: `sync:device:bootstrap:accepted`

```json
{
  "event": "sync:device:bootstrap:accepted",
  "status": "success",
  "data": {
    "sessionId": "…",
    "primaryDeviceId": "…",
    "nextBatchIndex": 1,
    "totalBatches": 5,
    "estimatedDuration": 20
  }
}
```

`estimatedDuration` is a **UI hint** in seconds (capped). Do not treat
it as a hard deadline.

---

## 11. Mobile → `sync:device:bootstrap:batch`

`batchIndex` is **1-based**. Send in order: first `1`, then whatever
`nextBatchIndex` the ack returns.

```json
{
  "sessionId": "…",
  "targetDeviceId": "<web device id>",
  "batchIndex": 1,
  "clientState": {
    "folders": "optional standard-base64 ciphertext",
    "lockState": "optional standard-base64 ciphertext"
  },
  "conversations": [
    {
      "conversationId": "…",
      "receiverUserId": "…",
      "receiverDisplayName": "optional",
      "folderIds": ["optional non-empty UUIDv7 array"],
      "receiverUnreadMessage": 0,
      "messages": [
        {
          "messageId": "…",
          "messageType": "text",
          "messageStatus": "optional: SENT | DELIVERED | READ",
          "replyToMessageId": "optional",
          "isForward": false,
          "isOutgoing": true,
          "ciphertext": "…",
          "timestamp": 1716553200000,
          "canSeen": true
        }
      ]
    }
  ]
}
```

### `clientState` (optional, **batchIndex 1 only**)

Encrypted user-level state for the new web device (folder catalog,
lock password, …). Omit entirely on later batches.

| Field | Rules |
| --- | --- |
| `clientState` | Optional object. **Only on `batchIndex == 1`**. If set, at least one of `folders` / `lockState` must be non-empty |
| `folders` | Optional. If present, standard base64 ciphertext (same rules as message `ciphertext`) |
| `lockState` | Optional. If present, standard base64 ciphertext |

Gateway never decrypts. Stored with the batch; web reads it from
`get:conversions:ack` for batch 1. More keys may be added later inside
the same object.

### Conversation rules

| Field | Rules |
| --- | --- |
| `conversationId` | Required, length 20–100 |
| `receiverUserId` | Required, UUIDv7 |
| `receiverDisplayName` | Optional. Omit or empty is fine |
| `folderIds` | Optional. Omit entirely is fine. If present, must be a **non-empty** array of UUIDv7 folder ids (`[]` rejected) |
| `receiverUnreadMessage` | Required integer ≥ 0. `0` is valid. Missing / negative rejected |
| `messages` | Array (may be empty) |
| `conversations` | May be `[]`. Length must be ≤ `chatsBatchSize` |

### Message rules

| Field | Rules |
| --- | --- |
| `messageId` | Required, UUIDv7 |
| `messageType` | Required enum (see below) |
| `messageStatus` | Optional. Omit or empty is fine. If present, must be `SENT`, `DELIVERED` or `READ` (uppercase); anything else is rejected |
| `replyToMessageId` | Optional. If present and non-empty, must be UUIDv7 |
| `isForward` | Required boolean |
| `isOutgoing` | Required boolean (`true` = sent by this user) |
| `ciphertext` | Required, **standard Base64**, length 1–65536. Opaque — never log |
| `timestamp` | Required, int64 (unix ms) |
| `canSeen` | Optional boolean. Omit → `true`. Explicit `false` is stored as-is (same meaning as `DIRECT_MESSAGE_SEND`) |

`messageType` (lowercase):

`text` · `image` · `video` · `audio` · `document` · `voice` ·
`location` · `camera_video` · `call`

Empty `conversations` is stored as `[]`, never JSON `null`.

### `batch:ack` — same event name, two shapes

| Recipient | `data` |
| --- | --- |
| **Web** | `{ sessionId, batchIndex, isLastBatch }` — **no conversations** |
| **Mobile** | `{ sessionId, nextBatchIndex, targetDeviceId, batchIndex, isLastBatch }` |

**Web** `batch:ack`:

```json
{
  "event": "sync:device:bootstrap:batch:ack",
  "status": "success",
  "data": {
    "sessionId": "…",
    "batchIndex": 1,
    "isLastBatch": false
  }
}
```

**Mobile** `batch:ack`:

```json
{
  "event": "sync:device:bootstrap:batch:ack",
  "status": "success",
  "data": {
    "sessionId": "…",
    "nextBatchIndex": 2,
    "targetDeviceId": "<web device>",
    "batchIndex": 1,
    "isLastBatch": false
  }
}
```

`isLastBatch` is `true` iff `totalBatches > 0` **and**
`batchIndex === totalBatches`. Both sides get the **same** flag.

On the **last** batch, `nextBatchIndex` does **not** advance past
`totalBatches`. Use `isLastBatch`, not a “next index beyond total”, to
stop.

Duplicates (re-send of an already delivered index) are idempotent: the
same ack is sent again to **both** web and mobile. Do not apply the
batch twice in UI; key on `(sessionId, batchIndex)`.

Out-of-order indexes, wrong session, not primary, too many
conversations, or session not `in_progress` →
`sync:device:bootstrap:cancelled` to mobile **and** web (see §16).

Undecodable body → `sync:error` with an `INVALID_PAYLOAD…` code (mobile
socket only). Field validation failure → `cancelled` (mobile only).

---

## 12. Web → `sync:device:bootstrap:get:conversions`

Pull the conversations the server stored for one batch. Call this
**after** the matching web `batch:ack` (or after reconnect via
`session:info`).

```json
{
  "sessionId": "…",
  "batchIndex": 1
}
```

| Field | Rules |
| --- | --- |
| `sessionId` | Required UUIDv7, must match **this web device's** session |
| `batchIndex` | Required integer ≥ 0 (use 1-based indexes you actually received) |

**Who:** `user.web` only. Mobile → `ADMIN_NOT_ALLOWED`.

Session must exist, belong to this socket's device, match `sessionId`,
and be **`in_progress`**. Missing batch blob → `INVALID_PAYLOAD`.

### Outbound: `sync:device:bootstrap:get:conversions:ack`

```json
{
  "event": "sync:device:bootstrap:get:conversions:ack",
  "status": "success",
  "data": {
    "sessionId": "…",
    "batchIndex": 1,
    "conversations": [],
    "clientState": {
      "folders": "…",
      "lockState": "…"
    }
  }
}
```

`conversations` is the **same array** the mobile uploaded (including
optional `receiverDisplayName` / `folderIds` / `messageStatus` /
`replyToMessageId` when they were sent). Empty batch → `[]`.

`clientState` is present only when mobile sent it on **batch 1**;
omitted otherwise. Decrypt / persist locally. Ciphertext stays opaque.

---

## 13. Either side → `sync:device:bootstrap:session:info`

Read-only. Mutates nothing. Use after reconnect, to resume, or to
confirm `completed`.

**Send**

```json
{ "deviceId": "<web device id>" }
```

`deviceId` is required UUIDv7 — the **web** device whose session you
want (the session is keyed by that device).

**Who**

| Role | Allowed `deviceId` |
| --- | --- |
| `user.web` | **Only** this socket's own device |
| `user.mobile` | Any of **this user's** devices |

Mismatch / missing session → `sync:error` `INVALID_PAYLOAD…`.

**Receive** (same event name, `status: "success"`)

```json
{
  "event": "sync:device:bootstrap:session:info",
  "status": "success",
  "data": {
    "sessionId": "…",
    "primaryDeviceId": "…",
    "nextBatchIndex": 2,
    "totalBatches": 5,
    "chatsBatchSize": 10,
    "targetDeviceId": "<echo of input deviceId>",
    "status": "in_progress"
  }
}
```

`targetDeviceId` echoes the queried `deviceId`. `sessionId` is the
live session id — persist it for `get:conversions` / `completed`.

**Resume algorithm (web)**

1. `session:info` with own `deviceId`.
2. If error / no session → `request_bootstrap`.
3. If `status === "pending"` → keep waiting (or re-request; idempotent).
4. If `status === "in_progress"` → for each missing local batch
   `1 … nextBatchIndex-1` (and any acked index you have not pulled),
   call `get:conversions`. Then wait for remaining `batch:ack`s.
5. If `status === "completed"` → do not pull batches (blobs are gone).
   Treat history transfer as done.

---

## 14. Web → `sync:device:bootstrap:completed`

```json
{ "sessionId": "…" }
```

`sessionId` required UUIDv7.

**Who:** `user.web` only. Mobile → `ADMIN_NOT_ALLOWED`.

**Success: no extra ACK** to the web sender. Confirm with
`session:info` (`status: "completed"`) if you need it.

Effects:

- Session `in_progress` → `completed` (idempotent if already
  `completed`).
- All stored batch blobs for that session are deleted.

Allowed only when the session belongs to this web device **and**
status is `in_progress` or `completed`. Other statuses / wrong id →
`cancelled` (web socket).

Do **not** emit this until local persistence of every pulled batch
succeeded.

---

## 15. `sync:error` codes

```json
{
  "event": "sync:error",
  "status": "error",
  "data": { "code": "INVALID_PAYLOAD" }
}
```

| `code` | Typical cause | Client action |
| --- | --- | --- |
| `INVALID_PAYLOAD` (or prefix) | Bad / missing fields, no session, wrong status for get-conversions, missing batch | Fix payload or abort / restart |
| `ADMIN_NOT_ALLOWED` | Mobile emitted a web-only event, or web-only path hit a mobile socket | Do not retry that event on this role |
| `BOOTSTRAP_NOT_ALLOWED` | This web device is not permitted to start bootstrap | Pairing / QR flow first |

The server does **not** return field-level validation text. Log the
code; do not show raw codes to end users.

---

## 16. `sync:device:bootstrap:cancelled`

```json
{
  "event": "sync:device:bootstrap:cancelled",
  "status": "success",
  "data": { "sessionId": "…" }
}
```

Listen on **both** clients. Abort the transfer UI for that
`sessionId`. Do not keep sending batches.

| Trigger | Who receives it |
| --- | --- |
| `accepted`: decoded but invalid (`sessionId` / `targetDeviceId` / `chatsCount`) | accepting (mobile) socket only |
| `accepted`: missing socket session | accepting socket only |
| `accepted`: unauthorized (wrong primary, session mismatch) or persist failure | accepting socket **and** web `targetDeviceId` |
| `batch`: field validation / marshal / infra failure | mobile socket only |
| `batch`: rejected by session rules (order, not primary, not `in_progress`, too many chats, …) | mobile socket **and** web `targetDeviceId` |
| `completed`: invalid `sessionId` after decode, complete not valid, or persist failure | originating (web) socket |

Undecodable `accepted` body is **ignored** (no cancelled, no
`sync:error`). Undecodable `batch` / `get:conversions` / `completed` /
`session:info` → `sync:error` `INVALID_PAYLOAD…` instead of cancelled
(except `completed` validator failures, which cancel).

`cancelled` does **not** always delete the Redis session. After
cancel, query `session:info` before assuming you can resume. If in
doubt, start a new `request_bootstrap` (reuse if the session still
exists).

---

## 17. Rate limits

Inbound events share two buckets (token bucket per socket). Current
defaults:

| Bucket | Capacity | Refill / sec | Events | Extra cost |
| --- | --- | --- | --- | --- |
| bootstrap | 30 | 5 | `request_bootstrap`, `accepted`, `completed` | `request_bootstrap` costs **2** |
| bootstrap_transfer | 200 | 50 | `batch`, `get:conversions`, `session:info` | 1 |

On exceed: Socket.IO event `rate_limit_exceeded` (not on `message`).
Wait `retry_after` seconds and retry. Do not tear down the socket.

---

## 18. Client checklists

### Web

1. `IDENTIFY`, then emit `sync:device:request_bootstrap`.
2. Store `sessionId`, `bootstrapTimeout`, `primaryStatus` from
   `started`.
3. Show waiting UI. If no `accepted` within `bootstrapTimeout`, show
   timeout (session may still be `pending`).
4. On `accepted`, store `totalBatches` / `estimatedDuration`. If
   `totalBatches === 0`, emit `completed`.
5. On each `batch:ack`, emit `get:conversions` for that `batchIndex`.
   Persist conversations. Ignore duplicate acks for the same index.
6. After `isLastBatch` **and** every conversion pull succeeded, emit
   `completed`.
7. On reconnect: `session:info` → resume (§13). Never call
   `get:conversions` after `completed`.
8. On `cancelled` / `BOOTSTRAP_NOT_ALLOWED` / `ADMIN_NOT_ALLOWED`,
   stop the UI.

### Mobile

1. Listen for `sync:device:bootstrap:requested`.
2. Prompt the user. Count chats **now**. Emit `accepted` with
   `sessionId`, `targetDeviceId`, `chatsCount`.
3. On `start_transfer`, page chats by `chatsBatchSize` and cap
   messages with `lastMessageCount`.
4. Emit `batch` for `nextBatchIndex`. Wait for mobile `batch:ack`.
   Next index = ack `nextBatchIndex`. Stop on `isLastBatch` or
   `totalBatches === 0`.
5. If ack is lost, **re-send the same** `batchIndex` (idempotent).
6. On `cancelled`, stop uploading.

### Both

- Ciphertext is opaque Base64. Never log it.
- Switch on `envelope.event` inside `message`.
- Do not send `userId` / own `deviceId` except `session:info.deviceId`
  and `targetDeviceId` (web device).

---

## 19. Minimal TypeScript shapes

```ts
type Envelope<E extends string, D> = {
  event: E;
  status: "success" | "error";
  data: D;
};

type BootstrapScope = {
  mode: "recent_per_chat";
  lastMessageCount: number;
};

type BatchMessage = {
  messageId: string;
  messageType:
    | "text"
    | "image"
    | "video"
    | "audio"
    | "document"
    | "voice"
    | "location"
    | "camera_video"
    | "call";
  messageStatus?: "SENT" | "DELIVERED" | "READ";
  replyToMessageId?: string;
  isForward: boolean;
  isOutgoing: boolean;
  ciphertext: string;
  timestamp: number;
};

type BatchConversation = {
  conversationId: string;
  receiverUserId: string;
  receiverDisplayName?: string;
  folderIds?: string[]; // omit OK; if set, non-empty UUIDv7[]
  receiverUnreadMessage: number;
  messages: BatchMessage[];
};

/** Optional on batchIndex 1 only; ≥1 of folders/lockState required. */
type ClientState = {
  folders?: string; // standard-base64 ciphertext
  lockState?: string; // standard-base64 ciphertext
};

type BootstrapBatch = {
  sessionId: string;
  targetDeviceId: string;
  batchIndex: number;
  clientState?: ClientState;
  conversations: BatchConversation[];
};

type GetConversionsAck = {
  sessionId: string;
  batchIndex: number;
  conversations: BatchConversation[];
  clientState?: ClientState;
};
```

---

## 20. Common mistakes

| Mistake | What happens |
| --- | --- |
| Mobile emits `request_bootstrap` / `get:conversions` / `completed` | `ADMIN_NOT_ALLOWED` |
| Web puts conversations on the wait for `batch` | They never arrive; use `get:conversions` |
| Web emits `completed` before pulling all batches | Batch blobs deleted; cannot fetch |
| Mobile sends `batchIndex: 0` or skips an index | `cancelled` (out of order) |
| Mobile sends more conversations than `chatsBatchSize` | `cancelled` |
| Treating duplicate `batch:ack` as a new page | Duplicate chats in UI |
| Using `nextBatchIndex > totalBatches` to detect done | Last batch does **not** increment past total; use `isLastBatch` |
| Inventing `sessionId` | Rejected (must be the server UUIDv7) |
| Hard-coding timeout 5s / lastMessageCount 30 | Stale; read `bootstrapTimeout` and `scope` from frames |
