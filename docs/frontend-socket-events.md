# Frontend: Socket.IO event contract

Implementation spec for **every client-facing socket event** on this
gateway. Hand this to web / iOS / Android.

**Audience.** Frontend / mobile clients.

If this file and the server disagree, trust the server:

1. Event names: `internal/domain/event/events.go`
2. Handlers under `internal/interfaces/socketio/handler/`
3. Domain wire types (especially `internal/domain/call`)

Deeper extracts (same wire, more detail):

- Groups (implementation order, one file per event): [`group-events/00-overview.md`](./group-events/00-overview.md)
- Groups (management Kafka payloads): [`frontend-group-state-changed.md`](./frontend-group-state-changed.md)
- Chat lock / unlock: [`frontend-chat-lock.md`](./frontend-chat-lock.md)
- Device bootstrap (`sync:device:*`): [`frontend-sync-device-bootstrap.md`](./frontend-sync-device-bootstrap.md)
- Call media path: [`frontend-call-join-with-webrtc-mute-toggle.md`](./frontend-call-join-with-webrtc-mute-toggle.md)
- ICE restart: [`frontend-call-restart-ice.md`](./frontend-call-restart-ice.md)
- Peer quality: [`frontend-call-peer-connection-quality.md`](./frontend-call-peer-connection-quality.md)

---

## 1. How the wire works

### Inbound (you → server)

```ts
socket.emit("EVENT_NAME", payload);
```

The **Socket.IO event name** is the logical name (`IDENTIFY`,
`DIRECT_MESSAGE_SEND`, `call:start`, …). Send **one JSON argument**
(object, `JSON.stringify`, or empty for events with no body).

`userId` / `deviceId` / `displayName` are **never** taken from your
payload. They come from the authenticated socket session.

### Outbound (server → you)

Almost every server frame arrives on the **fixed channel `message`**.
The real event lives **inside** the envelope:

```json
{
  "event": "DIRECT_MESSAGE_SEND_RESPONSE",
  "status": "success",
  "data": {}
}
```

```ts
socket.on("message", (envelope) => {
  switch (envelope.event) {
    case "IDENTIFY_ACK":
      break;
    case "BAD_REQUEST":
      break;
    // ...
  }
});
```

Switch on `envelope.event`, **not only** `status`. Several lifecycle
notices use `status: "success"` on purpose (`call:notfound`,
`group:notfound`, `group:fence:mismatch`, `call:busy`, `call:already:accepted`, …).

There is **no** `device:event` channel. Offline-replay events use the
same `message` envelope as realtime.

### Exceptions (not on `message`)

| Socket.IO event | When |
| --- | --- |
| `rate_limit_exceeded` | Inbound event was rate-limited |

### Dual-direction names

These strings are used **both** as inbound Socket.IO names **and** as
`envelope.event` outbound. They never collide: inbound is the emit
name; outbound is inside `message`.

| Name | Inbound meaning | Outbound meaning |
| --- | --- | --- |
| `user:presence:update` | Query one user | Privacy-gated presence reply |
| `DIRECT_MESSAGE_DELIVERED_ACK` | Receiver confirms delivery | Echo to the same socket |
| `DIRECT_MESSAGE_SEEN_ACK` | Receiver marks seen | Echo to the same socket |
| `call:rejected` | Decline / cancel a ringing call | Notify the other side / other devices |
| `call:ringing:accepted` | Callee accepted the ring UI | Notify caller device |
| `call:reconnected` | I recovered mid-call | Tell other members |
| `sync:device:bootstrap:accepted` | Mobile accepts bootstrap | Notify web |
| `sync:device:bootstrap:session:info` | Query session | Same-name reply |
| `PIN_CHAT_SYNC` / `ARCHIVE_CHAT_SYNC` | Set list flag | `RouteToUser` plaintext fan-out (includes origin) |
| `chat:folder:sync` / `chat:lock:state` | Sync request | Companion fan-out (plus `deviceEventSeq`) |

---

## 2. Connect, IDENTIFY, token refresh

### 2.1 Connect

Handshake identity is injected by the gateway / APISIX (headers such
as `X-User-Id`, `X-Device-Id`, `X-User-Role`, `X-Platform-Id`,
`X-User-Display-Name`, `X-Real-Ip`, `X-Token-Expire-Time`).

If identity is missing or invalid the socket is **disconnected
silently** — no error envelope.

Roles on the wire:

| `X-User-Role` | Meaning in this gateway |
| --- | --- |
| `user.mobile` | Primary / mobile (bootstrap accept + batch, token resume, `GET_MY_FULL_DEVICES`) |
| `user.web` | Web client (request bootstrap, get conversions, completed) |

### 2.2 `IDENTIFY` (required after connect)

**Send**

```json
{ "lastDeviceEventSeq": 0, "chatStatesUpdatedAfterMs": 1760000000000 }
```

| Field | Type | Required | Notes |
| --- | --- | --- | --- |
| `lastDeviceEventSeq` | `number` (int64) | no (default `0`) | Highest device-event seq you have applied. Must be ≥ 0. Negative → `BAD_REQUEST` + disconnect. Empty body → `0`. |
| `chatStatesUpdatedAfterMs` | `number` (int64) | no (default `0`) | Value of `chatStatesNextUpdatedAfterMs` from your previous `IDENTIFY_ACK`; `0` = all chats. Negative → `BAD_REQUEST` + disconnect. |

**Listen:** `IDENTIFY_ACK`

```json
{
  "event": "IDENTIFY_ACK",
  "status": "success",
  "data": {
    "profile": { "id": "<your userId>" },
    "config": {
      "socket": {
        "timestamp": 1716553200,
        "heartbeatIntervalMilliSeconds": 30100,
        "initialDelayMilliseconds": 1000,
        "maxDelayMilliseconds": 30000,
        "backoffMultiplier": 2,
        "jitterPercentage": 20,
        "maxAttempts": 8
      },
      "contacts": {
        "maxPhoneNumbers": 300
      },
      "chat": {
        "directMessageEditWindowMinutes": 30,
        "groupMessageInfoWindowDays": 7,
        "fileRetentionDays": 60
      },
      "call": {
        "incomingMissedAfterSeconds": 120
      }
    },
    "devices": ["<otherDeviceId>"],
    "messageStates": [],
    "chatStates": [
      {
        "chatId": "<uuid>",
        "peerSeenMsgId": "<uuid>",
        "peerDeliveredMsgId": "<uuid>",
        "mySeenMsgId": "<uuid>",
        "myDeliveredMsgId": "",
        "unreadCount": 3,
        "pinnedMsgIds": [],
        "locked": false,
        "archived": false,
        "pinned": false
      }
    ],
    "chatStatesNextUpdatedAfterMs": 1760000060000
  }
}
```

- `devices`: your **other** device IDs (current device excluded). `[]` is valid.
- `messageStates`: **deprecated, always `[]`.** Kept only so older clients
  don't break; it will be removed. Use `chatStates` instead.
- `chatStates`: each entry is a full snapshot of one chat; merge it into
  your local state by `chatId`. `[]` is valid. A chat may repeat across
  two consecutive `IDENTIFY`s; that is normal.
- `peer*` = ticks on your messages; `my*` and `unreadCount` = state of
  messages sent to you. An empty id means that cursor has not moved yet.
- `locked` / `archived` / `pinned` are **your** list flags for that chat
  (not the peer's). Offline recovery for lock / pin / archive uses these.
- Store `chatStatesNextUpdatedAfterMs` and send it on your next `IDENTIFY`.
  The value is opaque: do not compare it with a clock or change it.
- Drive heartbeat from `heartbeatIntervalMilliSeconds`.
- Drive reconnect backoff from the other `config.socket` fields.
- Cap each contacts-sync batch at `config.contacts.maxPhoneNumbers`.
- `config.chat.directMessageEditWindowMinutes`: a DIRECT message can be
  edited by its sender only within this many minutes after it was sent.
  Hide the "Edit" action once the window has passed.
- `config.chat.groupMessageInfoWindowDays`: a group message's
  `group:message:info` may be requested only within this many days after
  the message was stored. Hide / skip info once the window has passed.
- `config.chat.fileRetentionDays`: uploaded chat files remain available
  on the server for this many days. Treat older file URLs as expired.
- `config.call.incomingMissedAfterSeconds`: a `call:incoming:offline`
  received in `DEVICE_EVENT_BATCH` whose `timestamp` is older than this many seconds
  is shown as a missed call directly, without asking `call:status`.

If the server is ahead of your cursor it then emits an unsolicited
`DEVICE_EVENT_BATCH`. Apply those events, then paginate with
`DEVICE_SYNC_NEXT` until `hasMore: false`.

### 2.3 Token expiry (mobile)

On `auth:access-token:expired` (`status: "error"`,
`data.code: "ACCESS_TOKEN_EXPIRED"`):

1. Refresh the access token.
2. Send `auth:access-token:resume` `{ "accessToken": "<JWT>" }`.
3. **No success ACK.** Failure → `BAD_REQUEST` or `ACCESS_DENIED`.

This event is **mobile-only**. If the token is past the grace window
the socket is disconnected after the expired notice.

---

## 3. Errors

### Cross-cutting (on `message`)

```json
{
  "event": "BAD_REQUEST",
  "status": "error",
  "data": {
    "code": "BAD_REQUEST",
    "message": "The request was invalid."
  }
}
```

Switch on `data.code` (stable). `message` is generic — never field-level.

| `event` / `code` | What to do |
| --- | --- |
| `BAD_REQUEST` | Fix the request; do not retry the same payload |
| `ACCESS_DENIED` | Re-authenticate or stop |
| `INTERNAL_SERVER_ERROR` | Retry later |
| `NOT_FOUND` | You emitted an unknown event name |
| `auth:access-token:expired` / `ACCESS_TOKEN_EXPIRED` | Refresh token + `auth:access-token:resume` (mobile) |

### Sync subdomain

```json
{
  "event": "sync:error",
  "status": "error",
  "data": { "code": "INVALID_PAYLOAD" }
}
```

Known `code` values: `INVALID_PAYLOAD`, `ADMIN_NOT_ALLOWED`,
`BOOTSTRAP_NOT_ALLOWED`. Some handlers append a suffix for logs
(treat anything starting with `INVALID_PAYLOAD` as invalid payload).

### Rate limit (own channel)

```ts
socket.on("rate_limit_exceeded", (body) => {
  // body.event, body.limited_by, body.retry_after (seconds)
});
```

Socket stays connected. If you used `emitWithAck`, the ack is
`{ error: "rate_limited", retry_after }`.

---

## 4. Client implementation checklist

1. Connect, then emit `IDENTIFY` with your stored `lastDeviceEventSeq` and `chatStatesNextUpdatedAfterMs`.
2. Register **one** `socket.on("message", …)` and switch on `event`.
3. Register `rate_limit_exceeded` separately.
4. Apply `DEVICE_EVENT_BATCH.events[]` with the **same** router as realtime.
5. Persist `deviceEventSeq` from substrate events; use it as the next cursor.
6. Never put `userId` / `deviceId` in inbound payloads (except where this
   spec lists them: e.g. `GET_USER_DEVICES.userId`, bootstrap `targetDeviceId`).
7. Treat `ciphertext` as opaque. Never log it.
8. Fire-and-forget inbound (no success ACK): `CHAT_LEAVE`,
   `group:chat:join`, `group:chat:leave`, `CHAT_TYPING_START`,
   `CHAT_TYPING_END`, `auth:access-token:resume` (success),
   `sync:device:bootstrap:completed`, `call:reconnected`
   (no ack to sender).

---

## 5. Catalog (inbound → what comes back)

| You send | Payload | Success / fan-out |
| --- | --- | --- |
| `IDENTIFY` | `{ lastDeviceEventSeq?, appState?, chatStatesUpdatedAfterMs? }` | `IDENTIFY_ACK`; maybe `DEVICE_EVENT_BATCH` |
| `HEARTBEAT` | none | `HEARTBEAT_ACK` `{}` |
| `auth:access-token:resume` | `{ accessToken }` | none |
| `CHAT_JOIN` | `{ chatId, chatType, receiverId? }` | `CHAT_JOIN_ACK` |
| `CHAT_LEAVE` | same shape | none |
| `CHAT_TYPING_START` | `{ chatId, chatType, receiverId?, messageType? }` | fan-out `CHAT_TYPING_START` `{ chatId, senderId, chatType, messageType }` (DIRECT → peer; GROUP → other members) |
| `CHAT_TYPING_END` | `{ chatId, chatType, receiverId? }` | fan-out `CHAT_TYPING_END` |
| `user:presence:update` | `{ userId }` | same event, presence view |
| `user:presence:contacts` | `{ userIds[] }` (max 20) | `user:presence:contacts:ack` |
| `GET_MY_DEVICES` | none | `GET_MY_DEVICES_ACK` `{ devices[] }` |
| `GET_USER_DEVICES` | `{ userId }` (not self) | `GET_USER_DEVICES_ACK` `{ devices[] }` |
| `GET_MY_FULL_DEVICES` | none | `GET_MY_FULL_DEVICES_ACK` `{ devices[] }` (mobile only) |
| `DEVICE_SYNC_NEXT` | `{ lastDeviceEventSeq }` | `DEVICE_EVENT_BATCH` |
| `group:chat:join` | `{ groupId }` (UUIDv7) | when last-seen open: async `group:members:online` `{ groupId, onlineCount }`; closed → no side effects; miss → `group:notfound` (no join ack yet) |
| `group:chat:leave` | `{ groupId }` (UUIDv7) | when last-seen open: async `UnsubscribeGroup`; closed → no side effects; miss → `group:notfound` (no leave ack) |
| — (server push) | — | `group:presence:update` `{ groupId, status }` to group presence subscribers (`ONLINE` → +1, `OFFLINE` → −1) |
| `group:fence` | `{ groupId }` (UUIDv7) | `group:fence:ack` `{ groupId, epoch, participantHash, deviceHash, userIds[] }`; miss → `group:notfound` `{ groupId }` (status success) |
| `group:send:message` | `{ groupId, clientMessageId, epoch, participantHash, ciphertext, distributions? }` | `group:send:message:ack` `{ groupId, messageId, clientMessageId, sentAtMs, epoch, userIds }`; then `group:receive:message` to the roster's live sessions; miss → `group:notfound`; fence reject → `group:fence:mismatch` |
| `group:keys:get` | `{ queries[{groupId, senderDeviceId, epoch}] }` | `group:keys:get:ack` `{ keys[] }` (hits only; empty `[]` ok) |
| `group:keys:put` | `{ groupId, epoch, participantHash, distributions[1..64] }` | `group:keys:put:ack` `{ groupId, epoch, written }`; miss → `group:notfound`; fence reject → `group:fence:mismatch` (no `clientMessageId`) |
| `group:devices:register` | `{ groupId }` (UUIDv7; **web only**) | `group:devices:register:ack` (same fence JSON as `group:fence:ack`); miss → `group:notfound`; mobile → `ACCESS_DENIED` |
| `group:devices:get` | `{ groupId }` (UUIDv7; any member) | `group:devices:get:ack` `{ groupId, devices[], deviceHash }`; miss → `group:notfound` |
| `group:delete:message` | `{ groupId, targetMessageIds[1..30] }` (TIMEUUIDs) | `group:delete:message:ack` `{ groupId, targetMessageIds, userIds }` (all deleted); then `group:receive:message` per deleted id when `userIds` non-empty; miss → `group:message:notfound` `{ groupId, targetMessageIds }`; any not-owned → `ACCESS_DENIED` (nothing deleted) |
| `group:delete:message:me` | `{ groupId, targetMessageIds[1..30] }` (TIMEUUIDs) | `group:delete:message:me:ack` `{ groupId, targetMessageIds, deviceId }` to all of your live sessions (delete-for-me; always on a valid batch) |
| `group:edit:message` | `{ groupId, targetMessageId, clientMessageId, epoch, participantHash, ciphertext, distributions? }` | `group:edit:message:ack` `{ …, userIds }`; then `group:receive:message` to the roster; fence reject → `group:fence:mismatch`; unknown original → `group:message:notfound`; not owner → `ACCESS_DENIED` |
| `group:clear:chat` | `{ groupId }` (UUIDv7) | `group:clear:chat:ack` `{ groupId, clearedBefore, clearedAtMs, deviceId }` to all of your live sessions (clear chat for me) |
| `group:read:mark` | `{ groupId, lastReadMessageId }` (TIMEUUID) | `group:read:mark:sync` `{ groupId, lastReadMessageId, lastReadAtMs, deviceId }` to your devices (including the sender) when the mark took |
| `group:unread:get` | `{ groupIds: [...] }` (1..N UUIDv7; N from gateway `group_messaging.max_unread_groups`, default 30) | `group:unread:get:ack` `{ items: [{ groupId, unreadCount, capped, lastReadMessageId, lastMessageId }] }` to the calling socket; a group you are not a member of is absent |
| `group:messages:list` | `{ groupId, beforeMessageId?, limit? }` | `group:messages:list:ack` `{ groupId, items, hasMore }` to the calling socket; miss → `group:notfound` |
| `DIRECT_MESSAGE_SEND` | see §7 | `DIRECT_MESSAGE_SEND_RESPONSE` + per-device fan-out |
| `EDIT_DIRECT_MESSAGE` | see §7 | `EDIT_DIRECT_MESSAGE_RESPONSE` + fan-out |
| `DIRECT_MESSAGE_DELIVERED_ACK` | `{ chatId, senderId, lastDeliveredMsgId }` | echo + maybe `DIRECT_MESSAGE_DELIVERED_CONFIRM` |
| `DIRECT_MESSAGE_SEEN_ACK` | `{ chatId, senderId, lastSeenMsgId }` | echo + maybe `DIRECT_MESSAGE_SEEN` |
| `DIRECT_MESSAGE_DELETE_FOR_ME_SYNC` | `{ chatId, messages[] }` | `…_ACK` + companion fan-out |
| `DIRECT_MESSAGE_DELETE_FOR_EVERYONE_SYNC` | `{ chatId, receiverId, messages[] }` | `…_ACK` + dual fan-out |
| `DIRECT_MESSAGE_CLEAR_SYNC` | `{ chatId }` | `…_ACK` + companion fan-out |
| `DIRECT_MESSAGE_DELETE_CHAT_SYNC` | `{ chatId }` | `…_ACK` + companion fan-out |
| `PIN_CHAT_SYNC` | `{ chatId, pinned }` | same event via `RouteToUser` `{ chatId, pinned, deviceId }` (includes origin; no separate ACK) |
| `ARCHIVE_CHAT_SYNC` | `{ chatId, archived }` | same event via `RouteToUser` `{ chatId, archived, deviceId }` (includes origin; no separate ACK) |
| `chat:folder:sync` | **top-level array** | `chat:folder:sync:ack` + fan-out |
| `chat:lock:state` | **top-level array** (mobile only; max 2) | `chat:lock:state:ack` `{}` + `chat:lock:state:sync` fan-out |
| `chat:lock` | `{ chatId }` | `chat:lock:ack` `{ chatId, deviceId }` to own sessions |
| `chat:unlock` | `{ chatId }` | `chat:unlock:ack` `{ chatId, deviceId }` to own sessions |
| `sync:device:request_bootstrap` | none | `…:started` + mobile `…:requested` |
| `sync:device:bootstrap:accepted` | `{ sessionId, targetDeviceId, chatsCount }` | `…:start_transfer` + web `…:accepted` |
| `sync:device:bootstrap:batch` | see §9 | `…:batch:ack` (two shapes) |
| `sync:device:bootstrap:session:info` | `{ deviceId }` | same event name |
| `sync:device:bootstrap:get:conversions` | `{ sessionId, batchIndex }` | `…:get:conversions:ack` |
| `sync:device:bootstrap:completed` | `{ sessionId }` | none (or `cancelled`) |
| `call:start` | see §10 | `call:ringing` + `call:incoming` or `call:busy` |
| `call:ringing:accepted` | `{ callRoomId }` | `call:ringing:accepted` to caller |
| `call:accept` | `{ callRoomId }` | `call:accepted` / already-accepted variants |
| `call:rejected` | `{ callRoomId }` | `call:rejected` to other devices |
| `call:join:with-webrtc` | `{ callRoomId }` | `call:join:with-webrtc:ack` |
| `call:connect:webrtc` | `{ callRoomId, transports[2] }` | `call:connect:webrtc:ack` |
| `call:restart:ice` | `{ callRoomId, transportId }` | `call:restart:ice:ack` |
| `call:produce` | `{ transportId, callRoomId, kind, rtpParameters }` | ack + `call:new:producer` |
| `call:consume` | `{ producerId, callRoomId, rtpCapabilities }` | `call:consume:ack` |
| `call:set:preferred:layers` | `{ callRoomId, consumerId, spatialLayer, temporalLayer? }` | ack |
| `call:get:producers` | `{ callRoomId }` | `call:get:producers:ack` |
| `call:mute:toggle` | `{ producerId, callRoomId, muted, kind? }` | ack + `call:muted` / `call:unmuted` |
| `call:status` | `{ callRoomId }` | `call:status:ack` or `call:notfound` |
| `call:reconnected` | `{ callRoomId }` | `call:reconnected` to others |
| `call:leaved` | `{ callRoomId }` | `call:ended` to whole room **including you** |

Unknown inbound name → `NOT_FOUND`.

---

## 6. Chat, typing, presence, devices

### `CHAT_JOIN`

```json
{
  "chatId": "<uuid>",
  "chatType": "DIRECT",
  "receiverId": "<uuidv7>"
}
```

`receiverId` is required when `chatType` is `DIRECT`.
`GROUP` / `CHANNEL` are rejected today (`BAD_REQUEST`).

**`CHAT_JOIN_ACK`**

```json
{
  "chatId": "<uuid>",
  "userId": "<receiverId>",
  "chatType": "DIRECT",
  "devices": ["<receiver device ids>"]
}
```

`devices` is always an array (never `null`). Empty list is not an error.
Presence is **not** on this ACK — query `user:presence:update`.

### `CHAT_LEAVE`

Same inbound shape. Fire-and-forget. Bad input is dropped silently.

### Typing

**Send start**

```json
{
  "chatId": "<uuid>",
  "chatType": "DIRECT",
  "receiverId": "<uuidv7>",
  "messageType": "text"
}
```

`messageType` optional; default `text`. Allowed:
`text`, `image`, `video`, `audio`, `document`, `voice`, `location`,
`camera_video`, `call`.

**You receive** (other party, not yourself)

```json
{ "chatId": "<uuid>", "senderId": "<userId>", "messageType": "text" }
```

**Send end:** `{ chatId, chatType, receiverId? }`  
**You receive:** `{ chatId, senderId }`

Bad typing payloads are dropped **silently** (no `BAD_REQUEST`).

### Presence query

**Send** `user:presence:update` `{ "userId": "<target>" }`

**Receive** same event:

```json
{
  "userId": "<target>",
  "presence": {
    "status": "ONLINE",
    "lastSeenAt": 1716553200000,
    "onlineDevices": 1
  }
}
```

Hidden / denied: `status: null`, `lastSeenAt: 0`, `onlineDevices: 0`.

**Batch:** `user:presence:contacts` `{ "userIds": ["…"] }` — max **20**,
all UUIDv7. Reply `user:presence:contacts:ack`
`{ "presences": [ { "userId", "presence" }, … ] }` in inbound order.

**Server push** `PRESENCE_UPDATE` (distinct name):

```json
{ "userId": "<who changed>", "status": "ONLINE", "lastSeenAt": 1716553200000 }
```

`status` is `ONLINE` | `OFFLINE`. Recipients are chosen server-side
(people in an active chat with that user).

### Devices

| Event | Who | Reply |
| --- | --- | --- |
| `GET_MY_DEVICES` | any | `{ devices: string[] }` other devices |
| `GET_USER_DEVICES` | any, `{ userId }` ≠ self | `{ devices: string[] }` all of target |
| `GET_MY_FULL_DEVICES` | **mobile only** | `{ devices: UserDeviceInfo[] }` |

Self-lookup on `GET_USER_DEVICES` → `BAD_REQUEST`. Non-mobile
`GET_MY_FULL_DEVICES` → `ACCESS_DENIED`. Empty `devices` is success.

```json
{
  "deviceId": "…",
  "displayName": "optional",
  "platform": "…",
  "os": "…",
  "osVersion": "…",
  "screenResolution": "…",
  "appVersion": "…"
}
```

**Server nudge** `user:update:devices` `{ "userId" }` — list changed;
re-fetch with `GET_MY_DEVICES` / `GET_USER_DEVICES`. Ephemeral (no replay).

**Server nudge** `DEVICE_OPK_LOW` `{ "remaining": "LOW" }` — this
device should upload more one-time prekeys. Ephemeral.

---

## 7. Direct messages (E2E)

All message bodies are **per-device ciphertext**. The gateway routes
them; it never decrypts.

`messageType` uses the same enum as typing.

### Send

```json
{
  "messageId": "<your client id>",
  "messageType": "text",
  "replyToMessageId": "<optional>",
  "isForward": false,
  "chatId": "<uuid>",
  "timestamp": 1716553200000,
  "receiverUserId": "<uuidv7>",
  "envelopes": [
    {
      "isSenderCompanion": false,
      "deviceId": "<target device>",
      "ciphertext": "<opaque>"
    }
  ]
}
```

`envelopes`: 1–5 items. `isSenderCompanion: true` → your other devices;
`false` → the receiver's devices.

**`DIRECT_MESSAGE_SEND_RESPONSE`** (your socket only)

```json
{
  "chatId": "<uuid>",
  "messageId": "<server uuidv7>",
  "clientMessageId": "<your original messageId>",
  "canSeen": true
}
```

Replace the optimistic id with `messageId`. Correlate via `clientMessageId`.
`canSeen` is `true` by default and `false` only when the receiver has blocked
you — the message is not delivered, so never expect a seen receipt for it.

The response is sent only after the server has stored the message. If you get
`INTERNAL_SERVER_ERROR` instead, the message was not accepted — resend it with
the **same** `messageId`; the server deduplicates on it, and a resend within
24 hours gets the **same** server `messageId` back in
`DIRECT_MESSAGE_SEND_RESPONSE`.

**Receiver devices** get `DIRECT_MESSAGE_DELIVERED` (includes
`deviceEventSeq`):

```json
{
  "messageId": "…",
  "messageType": "text",
  "replyToMessageId": "…",
  "isForward": false,
  "chatId": "…",
  "timestamp": 1716553200000,
  "receiverUserId": "…",
  "senderUserId": "…",
  "senderDeviceId": "…",
  "displayName": "…",
  "ciphertext": "…",
  "deviceEventSeq": 42
}
```

**Your other devices** get `DIRECT_MESSAGE_SYNC` (same shape; usually
no `displayName`) plus `deviceEventSeq` and `canSeen` — same meaning as in
`DIRECT_MESSAGE_SEND_RESPONSE` (`false` only when the receiver has blocked you).

### Edit

**Send** `{ messageId, chatId, receiverUserId, envelopes[] }`

**`EDIT_DIRECT_MESSAGE_RESPONSE`** `{ chatId, messageId }` (even if the
receiver blocked you — block is invisible to the sender).

- Receivers: `EDIT_DIRECT_MESSAGE` + `senderUserId` + `deviceEventSeq`
- Your companions: `EDIT_DIRECT_MESSAGE_SYNC` (**no** `senderUserId`) +
  `deviceEventSeq`

The response is sent only after the server has stored the edit. If you get
`INTERNAL_SERVER_ERROR` instead, the edit was not accepted. Unlike send,
edits are **not** deduplicated: every retry stores and delivers the edit
again with a new `deviceEventSeq`, so apply edits by `messageId` (highest
`deviceEventSeq` wins).

### Delivery / seen receipts

**Send** `DIRECT_MESSAGE_DELIVERED_ACK`

```json
{
  "chatId": "…",
  "senderId": "<original sender userId>",
  "lastDeliveredMsgId": "<uuidv7>"
}
```

Echo (same event, your socket): `{ chatId, lastDeliveredMsgId }`

When the ack moves the cursor of **your account** (any of your devices)
forward, the **original sender** gets `DIRECT_MESSAGE_DELIVERED_CONFIRM`
`{ chatId, lastDeliveredMsgId }` on all their live sessions. Older/duplicate
acks only echo locally.

- Apply ticks monotonically: ignore a confirm or seen whose `msgId` is not
  ahead of the one you already have. The same tick may arrive twice.
- A device that was offline gets these cursors in
  `IDENTIFY_ACK.chatStates` (`peer*` for ticks, `my*` for your own devices).

**Seen** is the same pattern:

| You send | Echo | First advance to sender |
| --- | --- | --- |
| `DIRECT_MESSAGE_SEEN_ACK` `{ chatId, senderId, lastSeenMsgId }` | same event `{ chatId, lastSeenMsgId }` | `DIRECT_MESSAGE_SEEN` `{ chatId, lastSeenMsgId }` |

`DIRECT_MESSAGE_SEEN` is **not** sent to the sender when either side
(sender or reader) has read receipts disabled (or the privacy lookup
fails). In that case the sender's `peerSeenMsgId` does not move either.
Your own companions still receive `DIRECT_MESSAGE_SEEN_SYNC`.

Confirm / seen broadcasts are **not** substrate events (no
`deviceEventSeq`).

### Delete / clear / pin / archive (companion sync)

Durable DB writes are REST. These events only sync **UI** across
devices.

| You send | Inbound shape | ACK | Companions receive |
| --- | --- | --- | --- |
| `DIRECT_MESSAGE_DELETE_FOR_ME_SYNC` | `{ chatId, messages: [{ deviceId, ciphertext }] }` (1–2) | `{ chatId }` | `DIRECT_MESSAGE_DELETED_FOR_ME` `{ chatId, ciphertext, senderDeviceId, deviceEventSeq }` |
| `DIRECT_MESSAGE_DELETE_FOR_EVERYONE_SYNC` | `{ chatId, receiverId, messages: [{ deviceId, isSenderCompanion, ciphertext }] }` (1–5) | `{ chatId }` | `DIRECT_MESSAGE_DELETED_FOR_EVERYONE` `{ chatId, ciphertext, senderId, senderDeviceId, deviceEventSeq }` |
| `DIRECT_MESSAGE_CLEAR_SYNC` | `{ chatId }` | `{}` | `DIRECT_MESSAGE_CLEAR_SYNC` `{ chatId, deviceEventSeq }` |
| `DIRECT_MESSAGE_DELETE_CHAT_SYNC` | `{ chatId }` | `{}` | `DIRECT_MESSAGE_CHAT_DELETED` `{ chatId, deviceEventSeq }` |
| `PIN_CHAT_SYNC` | `{ chatId, pinned }` | none (origin gets the fan-out) | `PIN_CHAT_SYNC` `{ chatId, pinned, deviceId }` to **all** of your devices |
| `ARCHIVE_CHAT_SYNC` | `{ chatId, archived }` | none (origin gets the fan-out) | `ARCHIVE_CHAT_SYNC` `{ chatId, archived, deviceId }` to **all** of your devices |
| `chat:folder:sync` | **top-level array** | `{}` | `chat:folder:sync` `{ senderDeviceId, ciphertext, deviceEventSeq }` |
| `chat:lock:state` (**mobile only**) | **top-level array** `[1..2]` | `{}` (`chat:lock:state:ack`) | `chat:lock:state:sync` `{ senderDeviceId, ciphertext, deviceEventSeq }` |

`PIN_CHAT_SYNC` / `ARCHIVE_CHAT_SYNC` are plaintext list-flag RPCs
(like `chat:lock` / `chat:unlock`): the server writes
`SetChatPinned` / `SetChatArchived` in message-state-service, then
fans out the same event name with `{ chatId, pinned|archived, deviceId }`
via `RouteToUser` (origin included — no separate ACK). They are **not**
stored in DeviceEventStore; offline devices recover from
`IDENTIFY_ACK.chatStates.pinned` / `.archived`. Historical pre-cutover
ciphertext rows may still appear in `DEVICE_EVENT_BATCH` as
`{ senderDeviceId, ciphertext, deviceEventSeq }` until drained.

Folder titles / chat ids for `chat:folder:sync` stay **inside** each
ciphertext. A cleared or deleted chat comes as plain `chatId`. The
originating device is excluded from folder / lock-state fan-out. Never
send title / chatId / folderId in plaintext on `chat:folder:sync`.

`DIRECT_MESSAGE_DELETE_FOR_EVERYONE_SYNC`: the `{ chatId }` ACK is sent
only after the server has stored the tombstones. If you get
`INTERNAL_SERVER_ERROR` instead, nothing was accepted. Tombstones are
**not** deduplicated: every retry stores and delivers them again with a
new `deviceEventSeq`, so for the same chat/ciphertext keep the one with
the highest `deviceEventSeq`.

`DIRECT_MESSAGE_DELETE_FOR_ME_SYNC`: same rules. The `{ chatId }` ACK is
sent only after the server has stored the companion events; on
`INTERNAL_SERVER_ERROR` nothing was accepted. There is no dedupe: every
retry stores and delivers `DIRECT_MESSAGE_DELETED_FOR_ME` again with a
new `deviceEventSeq`. Only your own other devices receive it — the chat
peer never does.

`DIRECT_MESSAGE_DELETE_CHAT_SYNC`: the inbound is just `{ chatId }`
(no `messages`, no ciphertext). `chatId` is **required**; the server
first deletes your chat state for that chat in message-state-service.
If that fails you get `INTERNAL_SERVER_ERROR` and nothing else happens;
retrying is safe because deleting an already-deleted chat state
succeeds. The server then looks up your other devices itself and sends
each one `DIRECT_MESSAGE_CHAT_DELETED` `{ chatId, deviceEventSeq }`.
The `{}` ACK is sent only after the server has stored those events; on
`INTERNAL_SERVER_ERROR` nothing was stored. There is no dedupe: every
retry stores and delivers `DIRECT_MESSAGE_CHAT_DELETED` again with a
new `deviceEventSeq`. With no other device, the chat state is deleted,
you get the `{}` ACK, and nothing is stored or delivered.

`DIRECT_MESSAGE_CLEAR_SYNC`: same rules as delete-chat. The input is
just `{ chatId }` (required; no `messages`, no ciphertext). The server
first deletes your chat state for `chatId`; if that fails you get
`INTERNAL_SERVER_ERROR` and nothing else happens. It then looks up your
other devices itself; with none, you get the `{}` ACK and nothing is
stored or delivered. Otherwise the `{}` ACK is sent only after the
server has stored the companion events; on `INTERNAL_SERVER_ERROR`
nothing was stored. No dedupe: every retry is delivered again with a new
`deviceEventSeq`. Your other devices receive it as
`event: "DIRECT_MESSAGE_CLEAR_SYNC"` with `{ chatId, deviceEventSeq }`.

`PIN_CHAT_SYNC`: emit `{ chatId, pinned }` (`chatId` required). On
success the server persists via `SetChatPinned` (idempotent: same value
again succeeds) and fans out `event: "PIN_CHAT_SYNC"` with
`{ chatId, pinned, deviceId }` to **all** of your live sessions,
including the origin — there is no separate ACK and no
`deviceEventSeq`. On `INTERNAL_SERVER_ERROR` the flag was not written
and nothing was fanned out; retry is safe. Offline devices pick up the
flag from `IDENTIFY_ACK.chatStates.pinned`.

`ARCHIVE_CHAT_SYNC`: same shape and rules as pin — emit
`{ chatId, archived }`; live fan-out is `event: "ARCHIVE_CHAT_SYNC"`
with `{ chatId, archived, deviceId }` (origin included). Persist via
`SetChatArchived`. Offline recovery via
`IDENTIFY_ACK.chatStates.archived`.

`chat:folder:sync`: emit a 1..2 top-level array of
`{ deviceId, ciphertext }`; ack is `chat:folder:sync:ack` with `{}`.
Listen for `chat:folder:sync` on other devices (and in
`DEVICE_EVENT_BATCH`); decrypt `ciphertext` locally; use
`senderDeviceId` to ignore your own device; dedupe / last-write via
`deviceEventSeq`. Never send title / chatId in plaintext.

`chat:lock:state` (**mobile only** — web gets `ACCESS_DENIED`): same
1..2 top-level array shape as folder. Ack is `chat:lock:state:ack`
`{}`. Companions receive **`chat:lock:state:sync`** (not the inbound
name) with `{ deviceEventSeq, senderDeviceId, ciphertext }` — also in
`DEVICE_EVENT_BATCH`. See [`frontend-chat-lock.md`](./frontend-chat-lock.md).

---

## 8. Offline replay (`DEVICE_EVENT_BATCH`)

**Send** `DEVICE_SYNC_NEXT` `{ "lastDeviceEventSeq": 42 }`

**Receive**

```json
{
  "event": "DEVICE_EVENT_BATCH",
  "status": "success",
  "data": {
    "events": [
      { "event": "DIRECT_MESSAGE_DELIVERED", "status": "success", "data": {} }
    ],
    "nextSeq": 80,
    "hasMore": true
  }
}
```

- Each `events[]` item is a **full envelope**. Route it like realtime.
- Next request: `lastDeviceEventSeq = nextSeq`.
- Stop when `hasMore: false`.
- `events` can be `[]` while `hasMore: true` (also as the batch right
  after `IDENTIFY`): the server skipped stored events it could not
  replay. Keep paging with `nextSeq`.
- Realtime may arrive **in parallel** during sync — apply both; use
  `deviceEventSeq` to ignore duplicates.

### Events that carry `deviceEventSeq`

`DIRECT_MESSAGE_DELIVERED`, `DIRECT_MESSAGE_SYNC`, `EDIT_DIRECT_MESSAGE`,
`EDIT_DIRECT_MESSAGE_SYNC`, `DIRECT_MESSAGE_DELETED_FOR_ME`,
`DIRECT_MESSAGE_DELETED_FOR_EVERYONE`, `DIRECT_MESSAGE_CLEAR_SYNC`,
`DIRECT_MESSAGE_CHAT_DELETED`, `chat:folder:sync`, `chat:lock:state:sync`,
`SESSION_LOGOUT`, `user:sync:contacts`.

Pre-cutover `PIN_CHAT_SYNC` / `ARCHIVE_CHAT_SYNC` ciphertext rows may
still appear in replay batches with `{ senderDeviceId, ciphertext,
deviceEventSeq }` until drained; live pin/archive traffic does **not**
use DeviceEventStore.

`SESSION_LOGOUT` data is only `{ deviceEventSeq }`. Treat it as a
trigger: clear local session and go to login. The server stores the
event before pushing it, so a device that was offline receives it on
replay. No dedupe: a redelivered request arrives again with a new
`deviceEventSeq`.

`user:sync:contacts` is sent to every device of the user **except** the
device that triggered the contacts update. A device that was offline
receives it on replay after reconnecting. `contacts` lists added
contacts; `removeContacts` (string array) and `changeType` (string)
are forwarded as-is from the contacts service. Both
arrays are always present (`[]` when empty). Events stored before
these fields existed replay with `removeContacts: []` and
`changeType: ""`. The server stores the event
before pushing it, so every `deviceEventSeq` you see is replayable. No
dedupe: a redelivered update arrives again with a new `deviceEventSeq`.

---

## 9. Device bootstrap (web ↔ mobile)

Used when a **new web** device needs history from the **primary mobile**.

**Full contract** (payloads, validation, resume, cancelled matrix,
rate limits, current timeouts):
[`frontend-sync-device-bootstrap.md`](./frontend-sync-device-bootstrap.md).

```
Web                         Server                      Mobile
 |-- request_bootstrap ---->|                             |
 |<-- bootstrap:started ----|                             |
 |                          |-- bootstrap:requested ----->|
 |                          |<-- bootstrap:accepted ------|
 |                          |-- start_transfer ---------->|
 |<-- bootstrap:accepted ---|                             |
 |                          |<-- bootstrap:batch ---------|
 |<-- batch:ack (light) ----|-- batch:ack (cursor) ------>|
 |-- get:conversions ------>|                             |
 |<-- get:conversions:ack --|                             |
 |-- completed ------------>|                             |
```

Web pulls ciphertext with `get:conversions` **before** `completed`.
Conversations are not on the web `batch:ack`. `session:info` now
includes `sessionId`. Read `bootstrapTimeout` / `scope.lastMessageCount`
from the frames (do not hard-code).

---

## 10. Calls

Enums (case-sensitive):

| Field | Values |
| --- | --- |
| `callType` | `VOICE`, `VIDEO` |
| `chatType` | `DIRECT`, `GROUP` |
| room `status` | `pending`, `inprogress`, `rejected`, `ended` |
| `kind` | `audio`, `video` (lowercase) |
| quality `status` | `poor`, `good` |

`callRoomId` is a server UUIDv7. Echo it as-is.

Opaque mediasoup fields (`routerRtpCapabilities`, `iceParameters`,
`iceCandidates`, `dtlsParameters`, `rtpParameters`, `rtpCapabilities`)
are **JSON strings**. `JSON.parse` them on the client.

Removed inbound names (do not send): `call:join`, `call:create:webrtc`,
`call:mute`, `call:unmute`, `call:reject`. Use `call:join:with-webrtc`,
`call:mute:toggle`, `call:rejected`.

### Start

```json
{
  "calleeId": "<uuidv7>",
  "callType": "VOICE",
  "chatType": "DIRECT",
  "envelopes": [
    { "receiverDeviceID": "<callee device uuid>", "ciphertext": "…" }
  ]
}
```

Note the envelope key: **`receiverDeviceID`** (capital `ID`).

**Caller** `call:ringing` `{ callRoomId }`  
**Each envelope device** `call:incoming`:

```json
{
  "deviceEventSeq": 42,
  "callRoomId": "…",
  "callerId": "…",
  "callerDeviceId": "…",
  "callerDisplayName": "…",
  "callType": "VOICE",
  "ciphertext": "…",
  "timestamp": 1791387052192
}
```

`call:incoming` is a persisted device event: track `deviceEventSeq` like
any other device event. `timestamp` is when the call was started (server
time, Unix ms). A device that was offline receives it on replay after
reconnect inside `DEVICE_EVENT_BATCH` as `call:incoming:offline` (same
`data` shape), possibly after the call ended — use `timestamp` to show an old
call as missed, and for a recent one call `call:status` with `callRoomId`
and ring only if the call is still active.

If the callee has blocked the caller: **`call:busy`** `{ calleeId }`
to the caller. No room is created. Do **not** tell the user they
were blocked.

Missing / unauthorized room on later events: **`call:notfound`**
`{ callRoomId }` with `status: "success"`. Close UI; do not probe.

### Ring accepted (pre-media)

Callee sends `call:ringing:accepted` `{ callRoomId }`.  
Caller device receives the same event `{ callRoomId }`.

### Accept

Callee sends `call:accept` `{ callRoomId }`.

**DIRECT:** first callee device wins.

| Event | Who | Client action |
| --- | --- | --- |
| `call:accepted` | Winner + caller device | Enter media. Data: `{ callRoomId, config: { urls, credential }, ciphertext?, callerDeviceId? }`. Ciphertext / `callerDeviceId` only on the **accepting** socket. |
| `call:accepted:by:another:device` | Your other ringing devices | Close incoming UI. **Do not** Reject / Cancel / join. |
| `call:already:accepted` | You sent accept too late | Close incoming UI. Do not join. |
| `call:already:accepted:by:this:device` | You retried accept | Ignore; already in the call. |

GROUP does not emit the already-accepted trio.

### Reject / cancel — `call:rejected`

**Send** `{ callRoomId }`. After the room is marked `rejected`:

| Who cancelled | Who receives `call:rejected` `{ callRoomId }` |
| --- | --- |
| **Caller** (same `userId` as `callerId`) | Every envelope `receiverDeviceID` only |
| **Callee** (anyone else) | `callerDeviceId` **and** every envelope device **except** this socket's `deviceId` |

Close ringing / outgoing UI. Do not treat this like `call:busy`.

### Media (after accept)

Order: `call:join:with-webrtc` → `call:connect:webrtc` → `call:produce`
/ `call:consume`.

**Join ack**

```json
{
  "callRoomId": "…",
  "routerRtpCapabilities": "<json string>",
  "sendTransport": {
    "id": "…",
    "iceParameters": "<json string>",
    "iceCandidates": "<json string>",
    "dtlsParameters": "<json string>"
  },
  "recvTransport": { "id": "…", "iceParameters": "…", "iceCandidates": "…", "dtlsParameters": "…" },
  "existingProducers": [{ "producerId": "…", "peerId": "…", "kind": "audio" }]
}
```

Consume `existingProducers` immediately (no extra poll required).
`call:get:producers` remains as a rare fallback.

**Connect** — exactly two transports:

```json
{
  "callRoomId": "…",
  "transports": [
    { "transportId": "…", "dtlsParameters": "<json string>" },
    { "transportId": "…", "dtlsParameters": "<json string>" }
  ]
}
```

Ack: `{ transports: [{ transportId, connected }] }`. `connected: false`
is forwarded, not turned into `BAD_REQUEST`.

**ICE blip** `call:restart:ice` `{ callRoomId, transportId }`  
Ack: `{ success, callRoomId, transportId, iceParameters? }`.
`success: false` → run full reconnect (`call:reconnected` + re-join).

**Produce** `{ transportId, callRoomId, kind, rtpParameters }`  
Ack `{ producerId }`. Others get `call:new:producer` `{ producerId, kind }`.

**Consume** `{ producerId, callRoomId, rtpCapabilities }`  
Ack `{ id, producerId, kind, rtpParameters }` (`id` is the consumer id).

**Preferred layers** `{ callRoomId, consumerId, spatialLayer, temporalLayer? }`  
Ack `{ success, spatialLayer, temporalLayer }`. If you omitted
`temporalLayer`, do not treat ack `0` as “pinned to temporal 0”.

**Mute** `{ producerId, callRoomId, muted: true|false, kind?: "audio"|"video" }`  
You: `call:mute:toggle:ack` `{ callRoomId, muted }`.  
Others: `call:muted` or `call:unmuted` `{ callRoomId, deviceId, kind }`.

**Quality (listen only)** `call:peer:connection:quality`

```json
{ "callRoomId": "…", "deviceId": "<peer>", "status": "poor" }
```

### Status / reconnect / leave

`call:status` `{ callRoomId }` → `call:status:ack`

```json
{
  "callType": "VOICE",
  "chatType": "DIRECT",
  "status": "inprogress",
  "callerId": "…",
  "calleeId": "…"
}
```

Not a participant / missing room → `call:notfound`.

`call:reconnected` `{ callRoomId }` — no ack to you; others receive
`{ callRoomId }`.

`call:leaved` `{ callRoomId }` → **`call:ended`** `{ callRoomId, userId }`
to **everyone including the leaver**. Tear down your own UI when you
see it. Spelling on the wire is `leaved`, not `left`.

---

## 11. Server-pushed (you never send these)

All on `message`, usually `status: "success"`.

| Event | `data` | Client action |
| --- | --- | --- |
| `SESSION_LOGOUT` | `{ deviceEventSeq }` | Log this device out |
| `user:update:devices` | `{ userId }` | Refetch device lists |
| `DEVICE_OPK_LOW` | `{ remaining: "LOW" }` | Upload OPKs |
| `user:sync:contacts` | `{ deviceEventSeq, contacts: [{ contactUserId, directChatId, contactPhone, contactDisplayName }], removeContacts: string[], changeType: string }` | Apply added `contacts` and `removeContacts` |
| `USER_BLOCKED` | `{ blockedId, blockerId }` | Update block UI |
| `USER_UNBLOCKED` | `{ blockedId, blockerId, unblockedAt? }` | Clear block UI |
| `user:update:profile` | `{ userId }` | Refresh **your** profile |
| `user:update:profile:picture` | `{ userId }` | Refresh **that contact's** avatar |
| `PRESENCE_UPDATE` | `{ userId, status, lastSeenAt }` | Update presence chip |
| `group:state:changed` | `{ action, data }` | See §12 |
| `call:peer:connection:quality` | `{ callRoomId, deviceId, status }` | Show poor/good uplink |

Blocking may also push a `user:presence:update` for the other party
(forced offline/online view).

---

## 12. Groups — fence read + `group:state:changed`

راهنمای پیاده‌سازی مرتب‌شده برای فرانت (هر ایونت یک فایل):
[`group-events/00-overview.md`](./group-events/00-overview.md).

### `group:fence` (client → server)

Call this **before** any group send so you have the current `epoch`,
`participantHash`, and `deviceHash`. Identity is the session; send only
`{ groupId }` (the gateway forwards session `userId` **and** `deviceId`
to group-messaging; never put `deviceId` in the JSON). Fence also
upserts this session device (web and mobile) so the ack `deviceHash`
includes you — mobile still must **not** emit `group:devices:register`.

- On `group:fence:ack`, cache `epoch` + `participantHash` + `deviceHash`
  (both hashes are 64-char lowercase hex) for the next send. `userIds`
  is never null. If `deviceHash` equals the cached value, the device set
  did not change — skip `group:devices:get`; if it changed, call it.
- On `group:notfound` `{ groupId }` (`status: "success"`), do **not**
  retry the same id as if you were a member — the group is missing or
  you are not an active member. Same envelope family as `call:notfound`.

### `group:send:message` (client → server)

Persist one ciphertext into group-messaging. Call `group:fence` first;
send with the cached `epoch` + hex `participantHash` only (do **not**
send `deviceHash` on this event). Ciphertext and `skdm` are **standard
base64**; the hash stays hex.

- On `group:send:message:ack`, keep `messageId` / `sentAtMs` / `userIds`.
  Empty `userIds` is a resend hit, not gone — and means no second live
  push (replay).
- Listen for `group:receive:message`; append like a list item; dedupe
  `messageId` against the ack. Offline members get nothing live —
  they `group:messages:list` on reconnect.
- On `group:fence:mismatch`, replace the cached fence from the payload
  **including** `deviceHash`, then retry send (unless `userIds` is empty
  — group gone).
- On `group:notfound`, do not retry as a member.
- Resend uses the same `clientMessageId` (GMS idempotency).
  Edit is `group:edit:message`; delete is `group:delete:message`.

### `group:keys:get` (client → server)

Call when you have ciphertext for `(groupId, senderDeviceId, epoch)`
but no local sender chain. Identity is the session; send only
`queries` (1..64). `skdm` on the ack is **standard base64**.

- If a query is missing from `keys`, there is no row for **this
  device** (offline at send, new device, or never distributed). Do
  **not** retry as `group:notfound`.
- Empty `keys: []` is a normal success.
- Live member delivery is still not on this gateway.

### `group:devices:register` (client → server)

**Web only.** Mobile must not emit this; the server returns
`ACCESS_DENIED`. Call when a web client opens a group (especially a
newly linked web) so others later see `deviceHash` change on fence.

- Send only `{ groupId }`. Identity is the session.
- On `group:devices:register:ack`, replace cached `epoch` /
  `participantHash` / `deviceHash` / `userIds` (same fields as
  `group:fence:ack`).
- On `group:notfound`, do not retry as a member.
- Do **not** expect other members to get a live “device added” event.
  They notice on the next `group:fence`.
- To fetch the actual device list after `deviceHash` changes, use
  `group:devices:get`.

### `group:devices:get` (client → server)

**Any platform** (unlike register). After `group:fence` / register ack:
if `deviceHash` equals cache, skip; else call this and replace cached
list + hash.

- Send only `{ groupId }`. Identity is the session.
- On `group:devices:get:ack`, store `devices` + `deviceHash` together.
- `devices: []` means nobody has registered a device yet (success, not
  a miss).
- On `group:notfound`, do not retry as a member.

### `group:keys:put` (client → server)

Upsert SKDMs for recipient devices without sending a chat message. Any
platform. Identity is the session.

- After a `deviceHash` change and `group:devices:get`, diff locally and
  put SKDMs for the new devices in batches of 1..64 `distributions`.
- Send the cached `epoch` + `participantHash` only (not `deviceHash`).
  `skdm` is **standard base64**; the hash stays hex.
- On `group:keys:put:ack` `{ groupId, epoch, written }`, `written` may
  be less than the batch size (GMS keeps the last SKDM per device).
- On `group:fence:mismatch`, replace the cached fence (including
  `deviceHash`) and retry. This mismatch has **no** `clientMessageId`.
- On `group:notfound`, do not retry as a member.
- Recipients are **not** pushed; they fetch with `group:keys:get`.
- Repeating a put overwrites the same SKDM row.

### `group:delete:message` (client → server)

Delete up to 30 of **your** group messages in one call. This deletes
messages, not the group. Any platform. Identity is the session.

- Send `{ groupId, targetMessageIds }` with 1..30 ids. Each id **is** a
  `messageId` from `group:send:message:ack` (a TIMEUUID / UUID v1, not
  v7). Duplicates are dropped.
- Do **not** send fence fields (`epoch`, `participantHash`).
- On `group:delete:message:ack` `{ groupId, targetMessageIds, userIds }`,
  every listed id was deleted. Empty `userIds` is all-replay — no
  second live push.
- Listen for `group:receive:message` with `messageType` 2; hide/apply
  `targetMessageId`; dedupe on the DELETE `messageId`.
- On `group:message:notfound` `{ groupId, targetMessageIds }`, those
  ids were **not** deleted (missing or not a body). This is **not**
  a success ack — do not hide them as deleted.
- On `ACCESS_DENIED`, at least one id is not your message and **none**
  of the batch was deleted. Retry without the foreign ids.
- Retrying as the owner is safe.

### `group:delete:message:me` (client → server)

Delete-for-me: hide up to 30 group messages for **this user only**. Any
platform. Identity is the session. Do **not** use it when the user means
delete-for-everyone — that is `group:delete:message`.

- Send `{ groupId, targetMessageIds }` with 1..30 TIMEUUIDs (send-ack
  `messageId`s). Duplicates are dropped.
- Do **not** send fence fields.
- On `group:delete:message:me:ack` `{ groupId, targetMessageIds, deviceId }`,
  hide those ids **locally for this user**. Other members still see them.
  The ack is pushed to all of your live sessions; use `deviceId` to
  recognize the device that submitted the hide.
- Any id is accepted (even one that is missing or not yours); there is
  no `ACCESS_DENIED` or not-found reply on this event.
- Retrying is safe.

### `group:edit:message` (client → server)

Replace the ciphertext of one of **your** group messages. Any platform.
Identity is the session. One message per call.

- Keep the original body's `messageId` (from `group:send:message:ack`)
  and send it as `targetMessageId`. Never send an edit / delete row id.
- Send the cached fence (`epoch` + hex `participantHash`) plus a new
  `clientMessageId`, the new `ciphertext` (base64), and optional
  `distributions` — same rules as send.
- On `group:edit:message:ack`, hide the old ciphertext locally and show
  the new one. Keep `targetMessageId` as the stable id of the message;
  `messageId` is the edit row. Keep `userIds`. Empty `userIds` is a
  resend hit — no second live push.
- Listen for `group:receive:message` with `messageType` 3; apply
  against `targetMessageId`; dedupe on the edit `messageId`.
- On `group:fence:mismatch`, replace the cached fence (including
  `deviceHash`) and retry with the same `clientMessageId`.
- On `group:message:notfound` `{ groupId, targetMessageIds: [id] }`, the
  original does not exist. On `ACCESS_DENIED`, you did not send it.
- On `group:notfound`, the group is gone.
- Retrying with the same `clientMessageId` is safe.

### `group:clear:chat` (client → server)

Clear chat for me: hide everything up to now in one group, for **this
user only**. Any platform. Identity is the session.

- Send `{ groupId }` only. No message ids, no fence fields — the server
  picks the cut.
- On `group:clear:chat:ack` `{ groupId, clearedBefore, clearedAtMs,
  deviceId }` (every live session of yours), drop local history with
  `messageId <= clearedBefore`. Keep showing messages that arrive
  after the cut. Use `deviceId` to recognize your own request.
- Other members are unchanged.
- Do **not** use this for delete-for-everyone (`group:delete:message`)
  or for hiding specific messages (`group:delete:message:me`).
- Retrying is safe; the cut only moves forward.

### `group:read:mark` (client → server)

Read watermark: you have read up to this message id in one group. Any
platform. Identity is the session. Moves the unread floor forward; does
**not** tell other members (not a read receipt). There is no separate
ack — only `group:read:mark:sync`.

- Send `{ groupId, lastReadMessageId }` with the newest message id you
  have rendered. No fence fields.
- On `group:read:mark:sync` `{ groupId, lastReadMessageId, lastReadAtMs,
  deviceId }`, set that group's badge to zero. You also receive this on
  the device that sent the mark; use `deviceId` to tell it was your own
  request. `lastReadAtMs` is the message's send time, not when you
  read it. If the submission was stale, nothing is pushed.
- Do **not** expect a count here — use `group:unread:get`.
- Retrying is safe; the watermark only moves forward.

### `group:unread:get` (client → server)

Batch badge read for groups you name. Any platform. Identity is the
session. Read-only — nothing is written.

- Send `{ groupIds: [...] }` with the groups currently on screen (1..N
  distinct UUIDv7s; N is gateway-configured, default 30). Duplicates are
  dropped.
- On `group:unread:get:ack` `{ items: [{ groupId, unreadCount, capped,
  lastReadMessageId, lastMessageId }] }`, update each group's badge.
  Render `N+` when `capped` is true.
- A requested group may be **absent** from `items` — you are not an
  active member, or the group does not exist. Treat it as "no badge"
  and stop asking for it.
- `lastMessageId` is the group's newest message (may be empty). Use it
  with `group:read:mark` to clear a badge without opening history.
- `items` is never `null` (empty list when nothing is authorized).
- Other devices and other members are **not** pushed.

### `group:messages:list` (client → server)

Newest-first history page for one group. Any platform. Identity is the
session. Read-only.

- Send `{ groupId }` when opening a group (first page). Optional
  `beforeMessageId` (TIMEUUID) and `limit` (`0` / omit = server default).
- On `group:messages:list:ack` `{ groupId, items, hasMore }`, render
  the page. While `hasMore`, request again with `beforeMessageId` =
  the last `messageId` of this page.
- `messageType`: `1` body, `2` delete, `3` edit. Render 2/3 as
  delete/edit of `targetMessageId`. `ciphertext` is standard base64
  (empty on delete).
- On `group:notfound`, leave this chat (unknown group or you are not
  a member — same reply).
- Other devices and other members are **not** pushed.

### `group:receive:message` (server → you)

You **do not send** this. Live timeline row after a fresh
`group:send:message`, `group:edit:message`, or all-success
`group:delete:message` — same shape as one `group:messages:list`
item plus `groupId`.

```json
{
  "event": "group:receive:message",
  "status": "success",
  "data": {
    "groupId": "<uuidv7>",
    "messageId": "<TIMEUUID>",
    "sentAtMs": 0,
    "messageType": 1,
    "senderUserId": "<uuidv7>",
    "senderDeviceId": "<uuidv7>",
    "epoch": 1,
    "ciphertext": "<standard base64>",
    "targetMessageId": ""
  }
}
```

- `messageType` `1` = new body (append). `messageType` `2` = delete of
  `targetMessageId` (empty `ciphertext`). `messageType` `3` = edit of
  `targetMessageId` (apply ciphertext to that body).
- Dedupe on `messageId` (the calling socket may also get the write
  ack). Offline sessions are not replayed here.

### `group:state:changed` (server → you)

You **do not send** this. One listener, then switch on `data.action`.

```ts
if (envelope.event !== "group:state:changed") return;
const { action, data } = envelope.data;
```

| `action` | You received it because | Suggested UI |
| --- | --- | --- |
| `group.created` | You are a founding member | Insert the group |
| `group.updated` | You are a current member | Patch name / description |
| `group.settings_updated` | You are a current member | Refresh settings |
| `group.you_were_added` | **You** were added | Insert the group |
| `group.member_added` | Someone else was added | Append `userIds` to roster |
| `group.you_were_removed` | **You** were kicked | Remove the group |
| `group.member_removed` | Someone else was kicked | Drop `userId` from roster |
| `group.you_left` | **You** left | Remove the group |
| `group.member_left` | Someone else left | Drop `userId` from roster |
| `group.your_role_changed` | **Your** role changed | Update your badge |
| `group.member_role_changed` | Someone else's role changed | Update that member |
| `group.you_became_owner` | **You** are the new owner | Refresh as owner |
| `group.ownership_transferred` | Someone else became owner | Set `newOwnerId` / demote previous |
| `group.deleted` | Group was deleted | Remove the group |

`you_*` frames are personal. Roster frames never include the subject
user.

Roles: `0` unspecified, `1` owner, `2` admin, `3` member.  
Join policy: `0` unspecified, `1` invite only, `2` anyone.

When `version` is present, ignore frames with
`incoming.version <= local.version`.

Full JSON examples: [`frontend-group-state-changed.md`](./frontend-group-state-changed.md).

---

## 13. Minimal TypeScript sketch

```ts
type Envelope<T = unknown> = {
  event: string;
  status: "success" | "error" | "warning" | "info";
  data: T;
};

socket.on("message", (envelope: Envelope) => {
  if (envelope.status === "error") {
    handleError(envelope);
    return;
  }
  switch (envelope.event) {
    case "IDENTIFY_ACK":
      startHeartbeat(envelope.data);
      break;
    case "DEVICE_EVENT_BATCH":
      for (const item of envelope.data.events) {
        // recurse into the same switch
      }
      if (envelope.data.hasMore) {
        socket.emit("DEVICE_SYNC_NEXT", {
          lastDeviceEventSeq: envelope.data.nextSeq,
        });
      }
      break;
    case "group:receive:message":
      // append / dedupe on messageId
      break;
    case "group:state:changed":
      handleGroup(envelope.data.action, envelope.data.data);
      break;
    default:
      handleDomain(envelope);
  }
});

socket.on("rate_limit_exceeded", (body) => {
  retryAfter(body.event, body.retry_after);
});
```

---

## 14. Inbound event index

`IDENTIFY`, `HEARTBEAT`, `auth:access-token:resume`,  
`CHAT_JOIN`, `CHAT_LEAVE`, `CHAT_TYPING_START`, `CHAT_TYPING_END`,  
`user:presence:update`, `user:presence:contacts`,  
`GET_MY_DEVICES`, `GET_USER_DEVICES`, `GET_MY_FULL_DEVICES`,  
`DEVICE_SYNC_NEXT`, `group:chat:join`, `group:chat:leave`, `group:fence`, `group:send:message`, `group:keys:get`,
`group:keys:put`,
`group:devices:register`, `group:devices:get`,
`group:delete:message`,
`group:delete:message:me`, `group:edit:message`, `group:clear:chat`,
`group:read:mark`, `group:unread:get`, `group:messages:list`,  
`DIRECT_MESSAGE_SEND`, `EDIT_DIRECT_MESSAGE`,  
`DIRECT_MESSAGE_DELIVERED_ACK`, `DIRECT_MESSAGE_SEEN_ACK`,  
`DIRECT_MESSAGE_DELETE_FOR_ME_SYNC`, `DIRECT_MESSAGE_DELETE_FOR_EVERYONE_SYNC`,  
`DIRECT_MESSAGE_CLEAR_SYNC`, `DIRECT_MESSAGE_DELETE_CHAT_SYNC`,  
`PIN_CHAT_SYNC`, `ARCHIVE_CHAT_SYNC`, `chat:folder:sync`, `chat:lock:state`,
`chat:lock`, `chat:unlock`,  
`sync:device:request_bootstrap`, `sync:device:bootstrap:accepted`,  
`sync:device:bootstrap:batch`, `sync:device:bootstrap:session:info`,  
`sync:device:bootstrap:get:conversions`, `sync:device:bootstrap:completed`,  
`call:start`, `call:ringing:accepted`, `call:accept`, `call:rejected`,  
`call:join:with-webrtc`, `call:connect:webrtc`, `call:restart:ice`,  
`call:produce`, `call:consume`, `call:set:preferred:layers`,  
`call:get:producers`, `call:mute:toggle`, `call:status`,  
`call:reconnected`, `call:leaved`.
