# HTTP API — `socket-gateway-service`

> Derived **strictly from the source code**. Behaviour that belongs to third-party libraries (Engine.IO / Socket.IO protocol handling) is marked as such rather than specified here.
> Architecture overview: [`ARCHITECTURE.md`](ARCHITECTURE.md).

---

## 1. Summary

This service has **no REST business API**. Its HTTP server (`internal/infrastructure/socketio/server.go`) registers exactly two routes on a single `http.ServeMux`:

| Method | Path | Purpose |
|---|---|---|
| any (intended `GET`) | `/health` | Static liveness probe |
| `GET` (WebSocket upgrade) | `{socketio.path}` (shipped YAML: `/socket.io/`) and everything below it | Engine.IO / Socket.IO endpoint — the real-time API |

All business operations are **Socket.IO events** carried over the second endpoint. They are specified in full in this document.

Frontend implementation guide for **group chat** (numbered, one file per event): [`group-events/00-overview.md`](group-events/00-overview.md).

| § | Content |
|---|---|
| 4 | Conventions: frames, pipeline, standard errors, throttling, recipient terms |
| 5 | Index of all 63 inbound (client → server) events |
| 6 | Each inbound event: input, validation, reply, pushes, errors |
| 7 | Every server-push event: payload, recipients, trigger |
| 8 | Offline replay (`DEVICE_EVENT_BATCH`) |
| 9 | Error reference across all layers |

There are no other listeners: no metrics, pprof or gRPC server.

### Server facts

| Item | Value | Source |
|---|---|---|
| Listen address | `:{server.internal_port}` (all interfaces). Shipped YAML: `8080` (local), `80` (develop, qa); Docker `EXPOSE 80` | `server.go`, `config/config.*.yaml` |
| Handler wrapping | `otelkit/httpkit.Handler(mux)` (OpenTelemetry HTTP instrumentation) | `server.go` |
| `ReadHeaderTimeout` | `socketio.ping_timeout` (shipped: `20s`). No read / write / idle timeouts are set | `server.go` |
| Unmatched paths | Standard `http.ServeMux` behaviour: `404 page not found` | `server.go` (no catch-all route) |
| Shutdown | Socket.IO server closed first, then `http.Server.Shutdown` bounded by `socketio.ping_timeout` | `server.go` |

---

## 2. `GET /health`

Static liveness endpoint.

- **Auth:** none.
- **Inputs:** none. No query, headers or body are read. No HTTP method restriction is applied (the route is registered with `HandleFunc("/health", …)`).
- **Validation:** none.
- **Behaviour:** always returns success. It does **not** check Redis, Kafka, NATS, gRPC peers or the routing subsystem. Dependency checks run only once at process startup, and a failure there makes the process exit with code `2` before the listener starts.

**Response:**

| Status | Body | Content-Type |
|---|---|---|
| `200 OK` | `ok` | Not set explicitly (Go `net/http` sniffs it as `text/plain; charset=utf-8`) |

There are no error responses defined for this route.

---

## 3. Socket.IO endpoint — `{socketio.path}`

Mounted with `mux.Handle(socketio.path, io.ServeHandler(nil))`. The path ends with `/`, so it matches the whole subtree. The Engine.IO/Socket.IO handshake, upgrade and framing are implemented by `zishang520/engine.io/v2` and a patched `zishang520/socket.io/v2` (`third_party/socket.io`). Protocol-level request/response formats and protocol error codes are library behaviour and are not defined in this repository.

### 3.1 Server options set by this service

| Option | Config key | Shipped value |
|---|---|---|
| Path | `socketio.path` (must start with `/`) | `/socket.io/` |
| Transports | `socketio.websocket_only: true` → only `websocket` | `true` (HTTP long-polling disabled) |
| Ping interval / timeout | `socketio.ping_interval` / `socketio.ping_timeout` (timeout < interval) | `25s` / `20s` |
| Max message size | `socketio.max_http_buffer_size` (bytes) | `1048576` |
| CORS origin | `socketio.cors_allowed_origins`. If it allows any origin → `*`, otherwise the list | `["*"]` |
| CORS credentials | `socketio.cors_allow_credentials` | `true` |
| Adapter | none (in-memory default) | — |

Only the default namespace `/` has a connection handler in this code.

### 3.2 Authentication (handshake headers)

The service does **not** verify a JWT or any token on this endpoint. It expects the upstream API gateway (APISIX, per code comments) to have authenticated the client and to inject the following **HTTP request headers**. Lookup is case-insensitive.

| Header | Required | Validation |
|---|---|---|
| `X-User-Id` | yes | UUIDv7 |
| `X-Device-Id` | yes | non-empty |
| `X-User-Role` | yes | exactly `user.mobile` or `user.web` |
| `X-Platform-Id` | yes | exactly `Android` or `Web` |
| `X-User-Display-Name` | yes | non-empty |
| `X-Real-Ip` | yes | non-empty (also used as the rate-limit IP) |
| `X-Token-Expire-Time` | yes | Unix seconds, Unix milliseconds (values ≥ 1e12), or RFC3339; must be in the future at connect time |

Source: `internal/application/socketsession/data.go` (`BuildSessionFromHeaders`), invoked from `internal/interfaces/socketio/hello/hello.go` (`OnConnect`).

### 3.3 Outcomes

Authentication happens **after** the Socket.IO connection is established (in the `connection` handler), not at the HTTP layer. The service therefore never returns `401` / `403` itself.

| Situation | Result |
|---|---|
| All headers valid, routing registration succeeds | Socket stays connected. The session is stored in memory and registered in the routing registry. No event is sent; the client is expected to send `IDENTIFY`. |
| Routing registration fails transiently | Socket stays connected. Registration is retried in the background (backoff 100ms→5s, bounded by `routing.conn_ttl`). |
| Any header missing / invalid, or token already expired | Server-side `socket.Disconnect(true)`. **No error envelope is emitted.** |
| Registration rejected as stale (a newer epoch exists for this socket) | Server-side disconnect. |
| Transport other than `websocket` while `websocket_only` is on, malformed handshake, disallowed origin, oversize message | Handled by the Engine.IO / Socket.IO library; exact status codes / error payloads are library-defined. |

### 3.4 After connection

Everything after the handshake is Socket.IO events. They are specified in full in §4–§8 below.

---

## 4. Socket.IO Conventions

### 4.1 Frames

| Direction | Socket.IO event name | Payload |
|---|---|---|
| Client → server | The business event name (e.g. `DIRECT_MESSAGE_SEND`) | The request object (or a top-level array for some `*_SYNC` events) |
| Server → client | Always **`"message"`** | Envelope `{ "event": "<NAME>", "status": "success" \| "error" \| "warning" \| "info", "data": {...} }` |
| Server → client (exception) | `rate_limit_exceeded` | Raw object, not the envelope (§4.4) |

The client dispatches on `payload.event`. All IDs described as UUIDv7 must be valid UUID version 7 strings.

### 4.2 Pipeline applied to every inbound event

Each event passes through these steps, in this order:

1. **Lane** (if `socketio.lanes.enabled`). The event is queued in its per-socket FIFO lane (presence / chat / chat_delete / chat_pin / receipt / call / group / default; see the index in §5). Events on the same lane are processed strictly in order.
2. **Auth guard.** The in-memory session from the handshake is re-validated, including token expiry. `auth:access-token:resume` is exempt.
   - Expired within `auth.access_token_expiry_grace_period`: the server emits `auth:access-token:expired` and still processes the event.
   - Expired past the grace window: the server emits `auth:access-token:expired`, then disconnects.
   - Invalid session: silent disconnect.
3. **Rate limiter** (if `ratelimit.enabled`). Per-user, then per-IP token bucket per event.
4. **Handler.** Decode, validate, execute, reply.

An event name not in §5 gets `NOT_FOUND`.

### 4.3 Standard error events

They are sent on `"message"` with `status: "error"` and `data: { code, message }`.

| `event` / `data.code` | `data.message` | When |
|---|---|---|
| `BAD_REQUEST` | `The request was invalid.` | Undecodable or invalid payload |
| `ACCESS_DENIED` | `You do not have permission to perform this action.` | `auth:access-token:resume` failure; `GET_MY_FULL_DEVICES` by a non-mobile role; `chat:lock:state` by a non-mobile role; `group:devices:register` by a mobile role; `group:delete:message` when any message in the batch was not sent by the session user (nothing is deleted); `group:edit:message` when the session user did not send the original body |
| `NOT_FOUND` | `The requested event is not registered.` | Unknown inbound event name |
| `INTERNAL_SERVER_ERROR` | `An unexpected error occurred.` | Infrastructure failure or panic |
| `auth:access-token:expired` (code `ACCESS_TOKEN_EXPIRED`) | `Your access token has expired.` | Per-event auth guard (§4.2) |

Domain-specific errors: `sync:error` `{code}` for bootstrap sync, `call:notfound` `{callRoomId}` (status `success`) for calls, `group:notfound` `{groupId}` (status `success`) for group miss, and `group:fence:mismatch` (status `success`) when a group write's fence is stale or the group is gone.

### 4.4 Throttling and overload

| Situation | Client sees | Socket |
|---|---|---|
| Rate limited | Raw event `rate_limit_exceeded` `{ event, limited_by: "user" \| "ip", retry_after: <seconds> }`. If the event was sent with an ack callback, the ack receives `{ error: "rate_limited", retry_after }`. | Kept; the event is dropped |
| Lane full | The ack callback (if any) receives `{ error: "overloaded", retry_after: 1 }` | Kept, unless `socketio.lanes.overflow_disconnect_after` consecutive overflows occur |
| Event exceeds `socketio.lanes.event_timeout` repeatedly | — | Subsequent events rejected or socket closed, per `socketio.lanes.on_abandon_limit` |

### 4.5 Recipient terms used below

| Term | Meaning |
|---|---|
| **caller socket** | Only the socket that sent the request |
| **user's sessions** | Every connected socket of that user, on any gateway node, including the sender's own |
| **device** | One specific (user, device) socket |
| **own other devices** | The sender user's devices except the originating device |

Delivery to sockets on other gateway nodes is transparent: directed routing is described in `ARCHITECTURE.md` §6.

---

## 5. Inbound Event Index (client → server)

All 63 inbound events registered by the gateway, grouped by area. "Reply" is the event returned to the caller socket.

| # | Event | Area | Lane | Reply to caller |
|---|---|---|---|---|
| 1 | `IDENTIFY` | Session | default | `IDENTIFY_ACK` (+ `DEVICE_EVENT_BATCH`) |
| 2 | `auth:access-token:resume` | Session | default | — (error: `ACCESS_DENIED`) |
| 3 | `HEARTBEAT` | Session | presence | `HEARTBEAT_ACK` |
| 4 | `app:state` | Session | presence | `app:state:ack` |
| 5 | `user:presence:update` | Presence | presence | `user:presence:update` |
| 6 | `user:presence:contacts` | Presence | default | `user:presence:contacts:ack` |
| 7 | `GET_MY_DEVICES` | Devices | default | `GET_MY_DEVICES_ACK` |
| 8 | `GET_MY_FULL_DEVICES` | Devices | default | `GET_MY_FULL_DEVICES_ACK` |
| 9 | `GET_USER_DEVICES` | Devices | default | `GET_USER_DEVICES_ACK` |
| 10 | `DEVICE_SYNC_NEXT` | Replay | default | `DEVICE_EVENT_BATCH` |
| 11 | `group:chat:join` | Group | group | `group:members:online` (async) / `group:notfound` |
| 11b | `group:chat:leave` | Group | group | — / `group:notfound` |
| 12 | `group:fence` | Group | group | `group:fence:ack` |
| 13 | `group:send:message` | Group | group | `group:send:message:ack` |
| 14 | `group:keys:get` | Group | group | `group:keys:get:ack` |
| 15 | `group:keys:put` | Group | group | `group:keys:put:ack` |
| 16 | `group:devices:register` | Group | group | `group:devices:register:ack` |
| 17 | `group:devices:get` | Group | group | `group:devices:get:ack` |
| 18 | `group:delete:message` | Group | group | `group:delete:message:ack` / `group:message:notfound` |
| 19 | `group:delete:message:me` | Group | group | `group:delete:message:me:ack` |
| 20 | `group:edit:message` | Group | group | `group:edit:message:ack` / `group:fence:mismatch` / `group:message:notfound` |
| 21 | `group:clear:chat` | Group | group | `group:clear:chat:ack` |
| 22 | `group:read:mark` | Group | group | `group:read:mark:sync` |
| 23 | `group:unread:get` | Group | group | `group:unread:get:ack` |
| 24 | `group:messages:list` | Group | group | `group:messages:list:ack` / `group:notfound` |
| 25 | `CHAT_JOIN` | Chat | chat | `CHAT_JOIN_ACK` |
| 26 | `CHAT_LEAVE` | Chat | chat | — |
| 27 | `CHAT_TYPING_START` | Chat | presence | — |
| 28 | `CHAT_TYPING_END` | Chat | presence | — |
| 29 | `DIRECT_MESSAGE_SEND` | Direct message | chat | `DIRECT_MESSAGE_SEND_RESPONSE` |
| 30 | `EDIT_DIRECT_MESSAGE` | Direct message | chat | `EDIT_DIRECT_MESSAGE_RESPONSE` |
| 31 | `DIRECT_MESSAGE_DELIVERED_ACK` | Receipts | receipt | `DIRECT_MESSAGE_DELIVERED_ACK` |
| 32 | `DIRECT_MESSAGE_SEEN_ACK` | Receipts | receipt | `DIRECT_MESSAGE_SEEN_ACK` |
| 33 | `DIRECT_MESSAGE_DELETE_FOR_ME_SYNC` | Multi-device sync | chat | `DIRECT_MESSAGE_DELETE_FOR_ME_SYNC_ACK` |
| 34 | `DIRECT_MESSAGE_DELETE_FOR_EVERYONE_SYNC` | Multi-device sync | chat | `DIRECT_MESSAGE_DELETE_FOR_EVERYONE_SYNC_ACK` |
| 35 | `DIRECT_MESSAGE_CLEAR_SYNC` | Multi-device sync | chat | `DIRECT_MESSAGE_CLEAR_SYNC_ACK` |
| 36 | `DIRECT_MESSAGE_DELETE_CHAT_SYNC` | Multi-device sync | chat | `DIRECT_MESSAGE_DELETE_CHAT_SYNC_ACK` |
| 37 | `PIN_CHAT_SYNC` | List flag (`SetChatPinned`) | chat | same event via `RouteToUser` (includes origin) |
| 38 | `ARCHIVE_CHAT_SYNC` | List flag (`SetChatArchived`) | chat | same event via `RouteToUser` (includes origin) |
| 39 | `chat:folder:sync` | Multi-device sync | chat | `chat:folder:sync:ack` |
| 40 | `chat:lock:state` | Multi-device sync | chat | `chat:lock:state:ack` (mobile only) |
| 41 | `chat:lock` | Chat lock | chat | `chat:lock:ack` (RouteToUser) |
| 42 | `chat:unlock` | Chat lock | chat | `chat:unlock:ack` (RouteToUser) |
| 43 | `sync:device:request_bootstrap` | Bootstrap | default | `sync:device:bootstrap:started` |
| 44 | `sync:device:bootstrap:accepted` | Bootstrap | default | `sync:device:bootstrap:start_transfer` |
| 45 | `sync:device:bootstrap:batch` | Bootstrap | default | `sync:device:bootstrap:batch:ack` |
| 46 | `sync:device:bootstrap:session:info` | Bootstrap | default | `sync:device:bootstrap:session:info` |
| 47 | `sync:device:bootstrap:get:conversions` | Bootstrap | default | `sync:device:bootstrap:get:conversions:ack` |
| 48 | `sync:device:bootstrap:completed` | Bootstrap | default | — |
| 49 | `call:start` | Call | call | `call:ringing` |
| 50 | `call:rejected` | Call | call | — |
| 51 | `call:ringing:accepted` | Call | call | — |
| 52 | `call:accept` | Call | call | `call:accepted` |
| 53 | `call:join:with-webrtc` | Call | call | `call:join:with-webrtc:ack` |
| 54 | `call:connect:webrtc` | Call | call | `call:connect:webrtc:ack` |
| 55 | `call:restart:ice` | Call | call | `call:restart:ice:ack` |
| 56 | `call:produce` | Call | call | `call:produce:ack` |
| 57 | `call:consume` | Call | call | `call:consume:ack` |
| 58 | `call:set:preferred:layers` | Call | call | `call:set:preferred:layers:ack` |
| 59 | `call:get:producers` | Call | call | `call:get:producers:ack` |
| 60 | `call:mute:toggle` | Call | call | `call:mute:toggle:ack` |
| 61 | `call:status` | Call | call | `call:status:ack` |
| 62 | `call:reconnected` | Call | call | — |
| 63 | `call:leaved` | Call | call | — |

Unless stated otherwise:
- a payload that cannot be decoded or fails validation returns `BAD_REQUEST`;
- an infrastructure failure returns `INTERNAL_SERVER_ERROR`.

---

## 6. Inbound Events — Details

### 6.1 Session

#### `IDENTIFY`
Sent once after connecting to bootstrap the client.

- **Input** (all fields optional; an empty body is valid):
  - `lastDeviceEventSeq` (int64 ≥ 0): the last device event the client has applied.
  - `appState` (`"foreground"` | `"background"`; empty means foreground).
  - `chatStatesUpdatedAfterMs` (int64 ≥ 0): incremental chat-state cursor.
- **Validation:** a negative number or an unknown `appState` returns `BAD_REQUEST` and disconnects the socket.
- **Reply** `IDENTIFY_ACK`:
  ```json
  {
    "profile": { "id": "<userId>" },
    "config": {
      "socket": { "timestamp": 0, "heartbeatIntervalMilliSeconds": 0, "initialDelayMilliseconds": 0,
                  "maxDelayMilliseconds": 0, "backoffMultiplier": 0.0, "jitterPercentage": 0, "maxAttempts": 0 },
      "contacts": { "maxPhoneNumbers": 0 },
      "chat": { "directMessageEditWindowMinutes": 0 },
      "call": { "incomingMissedAfterSeconds": 0 }
    },
    "devices": ["<own other deviceIds>"],
    "messageStates": [],
    "chatStates": [{ "chatId": "", "peerSeenMsgId": "", "peerDeliveredMsgId": "", "mySeenMsgId": "", "myDeliveredMsgId": "", "unreadCount": 0 }],
    "chatStatesNextUpdatedAfterMs": 0
  }
  ```
  - `timestamp` is in Unix seconds.
  - `heartbeatIntervalMilliSeconds` is the configured interval plus 100–999 ms of jitter.
  - `messageStates` is always empty (deprecated).
  - `devices` and `chatStates` degrade to `[]` if their lookups fail.
- **Then:**
  - If there are stored device events after `lastDeviceEventSeq`, the server sends `DEVICE_EVENT_BATCH` (§8).
  - If the app state is foreground, the device becomes visible as online.
- **Errors:** an unexpected failure returns `INTERNAL_SERVER_ERROR` and disconnects.

#### `auth:access-token:resume`
Refreshes the token expiry of a mobile session without reconnecting. It bypasses the auth guard, so it works even after the grace window.

- **Input:** `{ "accessToken": "<JWT>" }` (required).
- **Validation:**
  - the session exists and its role is `user.mobile`;
  - the JWT is HS256-signed with the service secret and has `exp`;
  - its `userId` and `deviceId` claims equal the session's;
  - its `role` claim is `user.mobile`.
- **Success:** no reply. The session's token expiry is updated.
- **Errors:**
  - An undecodable body returns `BAD_REQUEST`.
  - Any verification failure returns `ACCESS_DENIED`; the socket stays connected.

#### `HEARTBEAT`
- **Input:** ignored.
- **Reply:** `HEARTBEAT_ACK` `{}`.
- **Side effects:** refreshes the socket's routing registration TTL. While the app is in the foreground, it also publishes a presence heartbeat.

#### `app:state`
- **Input:** `{ "appState": "foreground" | "background" }`. A missing or malformed body is treated as foreground.
- **Reply:** `app:state:ack` `{}`.
- **Side effects:** a state change publishes device online (foreground) or offline (background) presence.
- **Errors:** an unknown value returns `BAD_REQUEST`.

### 6.2 Presence

#### `user:presence:update`
- **Input:** `{ "userId": "<UUIDv7>" }` (trimmed).
- **Reply:** `user:presence:update`:
  ```json
  { "userId": "", "presence": { "status": "ONLINE|OFFLINE", "lastSeenAt": 0, "onlineDevices": 0 } }
  ```
  - Last-seen privacy and blocks are applied, and a denied or failed lookup returns the hidden shape.
  - When `userId` is the caller's own id, the reply is `ONLINE` without a lookup. `lastSeenAt` and `onlineDevices` are then `0`.
- **Errors:** `INTERNAL_SERVER_ERROR` if the resolver fails unexpectedly.

#### `user:presence:contacts`
- **Input:** `{ "userIds": ["<UUIDv7>", ...] }`, 1–20 entries.
- **Reply:** `user:presence:contacts:ack` `{ "presences": [{ "userId": "", "presence": { "status", "lastSeenAt", "onlineDevices" } }] }`, in request order.

### 6.3 Devices & replay

#### `GET_MY_DEVICES`
- **Input:** none.
- **Reply:** `GET_MY_DEVICES_ACK` `{ "devices": ["<deviceId>"] }`, excluding the calling device.

#### `GET_MY_FULL_DEVICES`
- **Input:** none.
- **Authorization:** caller role must be `user.mobile`; otherwise `ACCESS_DENIED`.
- **Reply:** `GET_MY_FULL_DEVICES_ACK` `{ "devices": [{ "deviceId", "displayName?", "platform", "os", "osVersion", "screenResolution", "appVersion", "location", "lastActivity" }] }`. Only `Web` platform devices are listed.

#### `GET_USER_DEVICES`
- **Input:** `{ "userId": "<UUIDv7>" }`. It must not be the caller's own id (`BAD_REQUEST`).
- **Reply:** `GET_USER_DEVICES_ACK` `{ "devices": ["<deviceId>"] }`.

#### `DEVICE_SYNC_NEXT`
- **Input:** `{ "lastDeviceEventSeq": <int64 ≥ 0> }`.
- **Reply:** `DEVICE_EVENT_BATCH` (§8), always sent, even when empty.
- **Errors:** a store failure returns `INTERNAL_SERVER_ERROR`.

### 6.3b Group reads

#### `group:chat:join`
Open-group signal (CHAT_JOIN counterpart). Validates `groupId`, then in parallel loads the roster via `GetGroupMemberIDs(groupId, "")` and the viewer's last-seen privacy via `LastSeenVisibilityClosed(userId)`. **No `group:chat:join:ack` yet.**

- **Input:** `{ "groupId": "<UUIDv7>" }` only.
- **Miss:** `group:notfound` `{ "groupId" }` with **status success** when the roster miss / caller is not an active member (enumeration-safe).
- **Last-seen closed:** membership succeeds but no subscribe / members-online side effects (privacy gate).
- **Side effects (only when last-seen is open; async, best-effort — do not block the inbound handler):**
  1. `PresenceSubscriber.SubscribeGroup(groupId, userId)` (Redis TTL from `redis.ttl.presence_subscribers`)
  2. `getgroupmembersonline.Execute(userId, targets)` → `group:members:online` `{ "groupId", "onlineCount" }` to the originating socket (`targets` = roster minus caller; no standalone inbound event)
- **Errors:** undecodable / invalid `groupId` → `BAD_REQUEST`. Roster / privacy failure / missing session userId → `INTERNAL_SERVER_ERROR`. Missing session → silent noop.

#### `group:chat:leave`
Close-group signal (CHAT_LEAVE counterpart / symmetric of `group:chat:join`). Same parallel roster + last-seen privacy gates. **No leave ack and no members-online emit.**

- **Input:** `{ "groupId": "<UUIDv7>" }` only.
- **Miss:** `group:notfound` `{ "groupId" }` with **status success** when the roster miss / caller is not an active member (enumeration-safe).
- **Last-seen closed:** membership succeeds but no unsubscribe side effect.
- **Side effect (only when last-seen is open; async, best-effort):** `PresenceSubscriber.UnsubscribeGroup(groupId, userId)` (`SREM presence:group:subs:{groupId}`).
- **Errors:** undecodable / invalid `groupId` → `BAD_REQUEST`. Roster / privacy failure / missing session userId → `INTERNAL_SERVER_ERROR`. Missing session → silent noop.

#### `group:fence`
Member read of the group-messaging-service roster fence so the client can build the next send. Identity is the session; inbound JSON is still `{ groupId }` only. The gateway places session `userId` **and** `deviceId` in the gRPC body. GMS requires an active member and, when `deviceId` is set, upserts that device into `group_devices` so the ack `deviceHash` includes it.

- **Input:** `{ "groupId": "<UUIDv7>" }` (trimmed). Never send `deviceId` in the JSON.
- **Reply:** `group:fence:ack`
  ```json
  {
    "groupId": "<uuidv7>",
    "epoch": 1,
    "participantHash": "<64-char lowercase hex>",
    "deviceHash": "<64-char lowercase hex>",
    "userIds": ["<uuidv7>", "..."]
  }
  ```
  `userIds` is never `null` (empty → `[]`). `participantHash` and `deviceHash` are lowercase hex, no `0x`; both keys are always present. `deviceHash` is **not** the device list — it is a cheap invalidation digest of active device IDs (including this session device after the upsert).
- **Miss:** `group:notfound` `{ "groupId" }` with **status success**, when the group has no `group_state` (`GROUP_NOT_FOUND`) or the caller is not an active member (`NOT_GROUP_MEMBER`). Same envelope family as `call:notfound` — the two cases are indistinguishable on the wire.
- **Errors:** undecodable / invalid `groupId` → `BAD_REQUEST`. Missing session `userId`/`deviceId` or downstream infra → `INTERNAL_SERVER_ERROR`.

#### `group:send:message`
Persist one group ciphertext into group-messaging-service. Identity is the session. **No member fan-out** on this gateway in this phase.

- **Input:**
  ```json
  {
    "groupId": "<UUIDv7>",
    "clientMessageId": "<1..128 chars>",
    "epoch": 1,
    "participantHash": "<64-char hex>",
    "ciphertext": "<standard base64>",
    "distributions": [
      {
        "recipientUserId": "<UUIDv7>",
        "recipientDeviceId": "<UUIDv7>",
        "skdm": "<standard base64>"
      }
    ]
  }
  ```
  `distributions` optional, max 64. Hash is hex; ciphertext/skdm are base64.
- **Reply:** `group:send:message:ack`
  ```json
  {
    "groupId": "<uuidv7>",
    "messageId": "<TIMEUUID canonical from GMS>",
    "clientMessageId": "<echo>",
    "sentAtMs": 0,
    "epoch": 1,
    "userIds": ["<uuid>", "<uuid>"]
  }
  ```
  Idempotent: same `(groupId, session device, clientMessageId)` returns the stored `messageId`.
  - `userIds` is the active GMS roster that accepted this write
    (same set as `group:fence:ack`). Never `null`.
  - Empty `userIds` means GMS replayed the same
    `(groupId, device, clientMessageId)` — do **not** treat that as
    group gone. Gone is `group:fence:mismatch` with empty `userIds`.
- **Live:** `group:receive:message` to every live session of each `userIds`
  entry:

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

  Same row shape as `group:messages:list` (`messageType` 1). The
  sending socket may see this **and** the ack; dedupe on
  `messageId`.
- **Miss:** `group:notfound` `{ "groupId" }` status success — GMS `GROUP_NOT_FOUND` (no `group_state`). Same as fence miss.
- **Fence mismatch:** `group:fence:mismatch` status success — `STALE_EPOCH` / `PARTICIPANT_MISMATCH` / `GROUP_GONE`. Payload is the current fence (hex `participantHash`, hex `deviceHash`, `userIds`, `epoch`) plus `clientMessageId`. Client replaces its cached fence. Empty participant hash + empty `userIds` means the group is gone (do not use empty `deviceHash` for gone).
- **Errors:** undecodable / invalid fields → `BAD_REQUEST`. Downstream infra → `INTERNAL_SERVER_ERROR`.
- After a fresh persist, the gateway `RouteToUsers` `group:receive:message`
  to `userIds` (including the sender). Replay (`userIds: []`) does
  not fan out. Routing failure does not fail the ack. Offline
  members are not replayed (they `group:messages:list`).
  DeviceEventStore / Kafka / push still not on this path.

#### `group:keys:get`
Batch point-lookup of SKDM rows for the **session device**. Identity is the session. GMS does not check membership or fence. **No fan-out.**

- **Input:**
  ```json
  {
    "queries": [
      {
        "groupId": "<UUIDv7>",
        "senderDeviceId": "<UUIDv7>",
        "epoch": 1
      }
    ]
  }
  ```
  `queries` required, 1..64.
- **Reply:** `group:keys:get:ack`
  ```json
  {
    "keys": [
      {
        "groupId": "<uuidv7>",
        "senderDeviceId": "<uuidv7>",
        "epoch": 1,
        "senderUserId": "<uuid or empty>",
        "skdm": "<standard base64>"
      }
    ]
  }
  ```
  Hits only, query order. A query with no row is omitted. `keys` is never `null` (no hits → `[]`).
- **Miss:** do **not** emit `group:notfound` / `group:fence:mismatch`.
- **Errors:** undecodable / invalid fields / empty batch → `BAD_REQUEST`. Downstream infra → `INTERNAL_SERVER_ERROR`.

#### `group:keys:put`
Upsert SKDM rows for recipient devices **without** a chat message. Identity is the session. Fence-gated like send. **No fan-out.** Any platform.

- **Input:**
  ```json
  {
    "groupId": "<UUIDv7>",
    "epoch": 1,
    "participantHash": "<64-char hex>",
    "distributions": [
      {
        "recipientUserId": "<UUIDv7>",
        "recipientDeviceId": "<UUIDv7>",
        "skdm": "<standard base64>"
      }
    ]
  }
  ```
  `distributions` required, 1..64. Hash is hex; skdm is base64. No `ciphertext`, no `clientMessageId`, no `deviceHash`.
- **Reply:** `group:keys:put:ack`
  ```json
  { "groupId": "<uuidv7>", "epoch": 1, "written": 1 }
  ```
  `epoch` is the accepted fence. `written` is the post-dedup row count (GMS keeps the last SKDM per recipient device), so it may be less than `distributions.length`.
- **Miss:** `group:notfound` `{ "groupId" }` status success — GMS `GROUP_NOT_FOUND`.
- **Fence mismatch:** `group:fence:mismatch` status success — current fence (`groupId`, `epoch`, `participantHash`, `deviceHash`, `userIds`) **without** `clientMessageId`. Client replaces its cached fence. Empty `userIds` means the group is gone.
- **Errors:** undecodable / invalid fields / empty or oversized `distributions` → `BAD_REQUEST`. Downstream infra → `INTERNAL_SERVER_ERROR`.
- Recipients are not pushed; they pull with `group:keys:get`. Repeating a put overwrites the same SKDM row.

#### `group:devices:register`
Web member announces this session device in one group (`RegisterGroupDevice` upsert). Identity is the session. **Web role only** (`user.web`). **No fan-out.**

- **Input:** `{ "groupId": "<UUIDv7>" }` only.
- **Reply:** `group:devices:register:ack` — **same JSON as** `group:fence:ack` (`groupId`, `epoch`, `participantHash`, `deviceHash`, `userIds`). Client replaces cached fence.
- **Miss:** `group:notfound` `{ "groupId" }` status success (no `group_state` or not an active member).
- **Access:** mobile role (`user.mobile`) → `ACCESS_DENIED` (same envelope as other role gates). Gate runs before GMS.
- **Errors:** undecodable / invalid `groupId` → `BAD_REQUEST`. Downstream infra → `INTERNAL_SERVER_ERROR`.
- Repeat of the same device is success (upsert).

#### `group:devices:get`
Member read of `group_devices`. Identity is the session. **Any member** (web and mobile). **No fan-out.** **No write.**

- **Input:** `{ "groupId": "<UUIDv7>" }` only.
- **Reply:** `group:devices:get:ack`
  ```json
  {
    "groupId": "<uuidv7>",
    "devices": [
      { "userId": "<uuidv7>", "deviceId": "<uuidv7>" }
    ],
    "deviceHash": "<64-char lowercase hex>"
  }
  ```
  `devices` is never `null` (empty → `[]`). `deviceHash` is always present; same encoding as fence. Not the user roster.
- **Miss:** `group:notfound` `{ "groupId" }` status success (no `group_state` or not an active member). Empty list is **not** a miss.
- **Errors:** undecodable / invalid `groupId` → `BAD_REQUEST`. Downstream infra → `INTERNAL_SERVER_ERROR`.
- Call after fence when `deviceHash` changed; skip when equal.

#### `group:delete:message`
Append one DELETE control row per original group message, in a batch of 1..30. Identity is the session. **No fence.** Any platform. Does **not** delete the group.

- **Input:**
  ```json
  {
    "groupId": "<UUIDv7>",
    "targetMessageIds": ["<TIMEUUID>", "..."]
  }
  ```
  Each id is a `messageId` from `group:send:message:ack` — a canonical lowercase UUID **v1** (TIMEUUID), not v7. Duplicates are dropped (first occurrence kept); 1..30 unique ids. No `epoch`, `participantHash`, `ciphertext`, or `clientMessageId`.
- **Reply:** `group:delete:message:ack`
  ```json
  { "groupId": "<uuidv7>", "targetMessageIds": ["<TIMEUUID>", "..."], "userIds": ["<uuid>", "<uuid>"] }
  ```
  Only when **every** target was deleted. `targetMessageIds` are the deleted ids. `userIds` is never `null`; empty means all-replay.
- **Live:** after an all-success **fresh** persist, one
  `group:receive:message` per deleted target (`messageType` 2, empty
  `ciphertext`, `targetMessageId` = original body) to `userIds`
  (including the sender). Replay (`userIds: []`) does not fan out.
  Mixed item-error still emits `group:message:notfound` only (no
  success ack, no receive). Routing failure does not fail the ack.
- **Message miss / not a body:** `group:message:notfound` (status `success`)
  ```json
  { "groupId": "<uuidv7>", "targetMessageIds": ["<TIMEUUID>", "..."] }
  ```
  Emitted instead of the success ack when any target was not deleted. `targetMessageIds` are the ids that were **not** deleted.
- **Not owner:** `ACCESS_DENIED`. If **any** body in the batch is not the caller's, GMS writes **nothing**. Another device of the same user is allowed.
- **Errors:** undecodable / invalid `groupId`, empty or >30 `targetMessageIds`, or a non-TIMEUUID id → `BAD_REQUEST`. Downstream infra → `INTERNAL_SERVER_ERROR`.
- Never emits `group:notfound` or `group:fence:mismatch`.

#### `group:delete:message:me`
Delete-for-me: hide 1..30 group messages for the session user only. GMS stores personal hide rows; the messages themselves are untouched and other members still see them. Identity is the session. **No fence. No owner check.** Any platform.

- **Input:** same JSON as `group:delete:message`:
  ```json
  {
    "groupId": "<UUIDv7>",
    "targetMessageIds": ["<TIMEUUID>", "..."]
  }
  ```
  TIMEUUID (UUID v1) ids, deduped (first kept), 1..30 unique. No fence fields.
- **Reply:** `group:delete:message:me:ack` via `RouteToUser` to every live session of the session user (including the originator):
  ```json
  { "groupId": "<uuidv7>", "targetMessageIds": ["<TIMEUUID>", "..."], "deviceId": "<uuidv7>" }
  ```
  Always sent when the batch is valid. `targetMessageIds` are the hidden ids (canonical, request order). `deviceId` is the submitting device so other devices can apply the hide; clients use it to recognize their own request. Routing failure does not fail the durable hide. Other members are not pushed.
- **Not owner / missing / control row:** still this ack — the hide is stored anyway. There is no `ACCESS_DENIED` and no `group:message:notfound` on this event.
- **Errors:** undecodable / invalid `groupId`, empty or >30 `targetMessageIds`, or a non-TIMEUUID id → `BAD_REQUEST`. Downstream infra → `INTERNAL_SERVER_ERROR`.
- Never emits `group:notfound` or `group:fence:mismatch`. Retrying is safe.

#### `group:edit:message`
Replace the ciphertext of one of **your** group messages. GMS appends an EDIT row pointing at the original; the original body is untouched. Identity is the session. Fence-gated like send. Any platform.

- **Input:**
  ```json
  {
    "groupId": "<UUIDv7>",
    "targetMessageId": "<TIMEUUID from group:send:message:ack>",
    "clientMessageId": "<1..128>",
    "epoch": 1,
    "participantHash": "<64 hex chars>",
    "ciphertext": "<standard base64, non-empty>",
    "distributions": []
  }
  ```
  One target (not a batch). `targetMessageId` is the original body's `messageId` (TIMEUUID / UUID v1) — not an edit or delete row. `distributions` is optional, same shape and max 64 as send.
- **Reply:** `group:edit:message:ack`
  ```json
  {
    "groupId": "<uuidv7>",
    "messageId": "<EDIT TIMEUUID>",
    "clientMessageId": "<echo>",
    "sentAtMs": 0,
    "epoch": 1,
    "targetMessageId": "<canonical original TIMEUUID>",
    "userIds": ["<uuid>", "<uuid>"]
  }
  ```
  Repeating the same `clientMessageId` as the owner is safe (same `messageId`, fence skipped). A new `clientMessageId` appends another EDIT row.
  - `userIds` is the active GMS roster that accepted this write. Never `null`.
  - Empty `userIds` means GMS replayed the same
    `(groupId, device, clientMessageId)` — do **not** treat that as
    group gone.
- **Live:** after a fresh persist, `RouteToUsers` `group:receive:message`
  to `userIds` (including the sender). Same envelope as send receive
  with `messageType: 3` and `targetMessageId` set to the original body.
  Replay (`userIds: []`) does not fan out. Routing failure does not
  fail the ack. Offline members are not replayed (they
  `group:messages:list`).
- **Fence mismatch:** `group:fence:mismatch` (status success) — same JSON as send, including `clientMessageId` and `deviceHash`.
- **Message miss:** `group:message:notfound` `{ "groupId", "targetMessageIds": ["<id>"] }` (status success) — unknown original body.
- **Group miss:** `group:notfound` `{ "groupId" }` (status success) — no `group_state` (rare; a missing group usually shows as a message miss).
- **Not owner:** `ACCESS_DENIED`. Another device of the same user is allowed.
- **Errors:** undecodable / invalid fields, empty ciphertext, or a control-row target (edit / delete row) → `BAD_REQUEST`. Downstream infra → `INTERNAL_SERVER_ERROR`.

#### `group:clear:chat`
Clear chat for me: store a personal watermark for the session user in one group. Older messages disappear for this user only; messages after the cut stay visible. Identity is the session. **No fence. No owner check.** Any platform. Not per-id hide, not delete-for-everyone, not group-service delete-group.

- **Input:** `{ "groupId": "<UUIDv7>" }`. No message ids, no fence fields. The cut is minted by the server.
- **Reply:** `group:clear:chat:ack` via `RouteToUser` to every live session of the session user (including the originator):
  ```json
  {
    "groupId": "<uuidv7>",
    "clearedBefore": "<TIMEUUID>",
    "clearedAtMs": 0,
    "deviceId": "<uuidv7>"
  }
  ```
  Hide every message with `messageId` ≤ `clearedBefore` **locally for this user**. Messages after the cut stay. Other members are unchanged. `deviceId` is gateway-only (never sent to GMS) so other devices can apply the cut; clients use it to recognize their own request. Routing failure does not fail the durable clear.
- **Errors:** undecodable / invalid / missing `groupId` → `BAD_REQUEST`. Downstream infra → `INTERNAL_SERVER_ERROR`.
- Never emits `ACCESS_DENIED`, `group:notfound`, `group:message:notfound`, or `group:fence:mismatch`. Retrying is safe: the watermark only moves forward (an older cut is never stored over a newer one).

#### `group:read:mark`
Read watermark for me: record that the session user has read up to a message id in one group. Moves the unread floor forward. Identity is the session. **No fence. No owner check.** Any platform. Not a read receipt to other members, not clear-chat, not hide. Does not return a count. There is no separate ack event.

- **Input:** `{ "groupId": "<UUIDv7>", "lastReadMessageId": "<TIMEUUID>" }`. No fence fields. The client supplies the id.
- **Reply:** `group:read:mark:sync` to every live session of the same user whenever the submitted mark took (echo equals submission):
  ```json
  {
    "groupId": "<uuidv7>",
    "lastReadMessageId": "<TIMEUUID>",
    "lastReadAtMs": 0,
    "deviceId": "<uuidv7>"
  }
  ```
  Includes the originating socket. `lastReadMessageId` is the watermark now in force. `lastReadAtMs` is the send instant of that message, not when you read it. `deviceId` is the session device that produced the mark (gateway-only; never sent to GMS) — clients use it to tell whether the frame came from their own request. If the submission was older than the stored mark, nothing is pushed. Other group members receive nothing.
- **Errors:** undecodable / invalid / missing `groupId` or `lastReadMessageId` → `BAD_REQUEST`. Downstream infra → `INTERNAL_SERVER_ERROR`.
- Never emits `ACCESS_DENIED`, `group:notfound`, `group:message:notfound`, or `group:fence:mismatch`. Retrying is safe: the watermark only moves forward.

#### `group:unread:get`

Batch badge read for groups the client names. Read-only — GMS derives
each count at read time from the user's read floor and writes nothing.

- **Payload:** `{ "groupIds": ["<uuidv7>", ...] }` — 1..N distinct ids
  (`N` = `group_messaging.max_unread_groups` in YAML, default 30; must
  stay at or under GMS `max_unread_groups`). Duplicates are collapsed;
  `userId` is never read from the payload.
- **Reply:** `group:unread:get:ack` to the originating socket only:

```json
{
  "event": "group:unread:get:ack",
  "status": "success",
  "data": {
    "items": [
      {
        "groupId": "0192f3c1-...",
        "unreadCount": 7,
        "capped": false,
        "lastReadMessageId": "a1b2c3d4-...",
        "lastMessageId": "e5f6a7b8-..."
      }
    ]
  }
}
```

- `capped` true means the real count may be higher (the 100 cap, a
  truncated bucket, or the 14-day lookback bound). Render `N+`.
- `lastReadMessageId` is empty when the user has no mark in that group.
- `lastMessageId` is the group's newest message (body or control row),
  empty when the group has none. A client that was offline can mark
  everything read with it, without fetching history.
- **A requested group may be absent from `items`.** That means the
  session user is not an active member, or the group does not exist —
  the two are deliberately indistinguishable. Treat it as "no badge"
  and stop requesting it.
- `items` is never `null`.
- **Errors:** `BAD_REQUEST` for a bad payload, an empty list, more than
  `max_unread_groups` distinct ids, or a non-UUIDv7 id.
  `INTERNAL_SERVER_ERROR` for infrastructure failure. There is no
  not-found or access-denied reply.

#### `group:messages:list`

Newest-first history page for one group. Read-only — GMS applies
join time, clear, hide, and delete-for-everyone, then returns raw
rows (body / delete / edit). Identity is the session.

- **Payload:** `{ "groupId": "<uuidv7>", "beforeMessageId": "<TIMEUUID>", "limit": 0 }`
  `beforeMessageId` omitted or empty = first page. `limit` omitted or
  `0` = server default (`group_messaging.max_list_page`, shipped 100).
  `userId` is never read from the payload.
- **Reply:** `group:messages:list:ack` to the originating socket only:

```json
{
  "event": "group:messages:list:ack",
  "status": "success",
  "data": {
    "groupId": "0192f3c1-...",
    "items": [
      {
        "messageId": "a1b2c3d4-...",
        "sentAtMs": 0,
        "messageType": 1,
        "senderUserId": "…",
        "senderDeviceId": "…",
        "epoch": 1,
        "ciphertext": "<standard base64>",
        "targetMessageId": ""
      }
    ],
    "hasMore": false
  }
}
```

- `messageType`: `1` body, `2` delete, `3` edit. `ciphertext` is empty
  on delete. `targetMessageId` is empty on body.
- Page again with `beforeMessageId` = the last `messageId` of this
  page while `hasMore` is true.
- `items` is never `null`.
- **Miss:** unknown group, removed member, and destroyed group all
  emit `group:notfound` `{ groupId }` — same event as
  `group:devices:get`. No `ACCESS_DENIED`.
- **Errors:** `BAD_REQUEST` for a bad payload (including a UUIDv7
  cursor or `limit` outside `1..max_list_page`). `INTERNAL_SERVER_ERROR`
  for infrastructure failure.

### 6.4 Chat

#### `CHAT_JOIN`
Opens a direct chat and subscribes the device to the peer's presence.

- **Input:** `{ "chatId": "<20–100 chars>", "chatType": "DIRECT" | "GROUP" | "CHANNEL", "receiverId": "<UUIDv7, required for DIRECT>" }`.
- **Validation:** only `DIRECT` is accepted; any other type returns `BAD_REQUEST`.
- **Reply:** `CHAT_JOIN_ACK`:
  ```json
  { "chatId": "", "userId": "<receiverId>", "chatType": "DIRECT", "devices": ["<receiver deviceIds>"], "canViewLastSeen": true }
  ```
  - `canViewLastSeen` follows the receiver's privacy settings; it is `false` if the lookup fails.
  - `devices` lists all receiver devices; it is `[]` if the lookup fails.
  - **Self chat** (`receiverId` is the caller): `devices` excludes the calling device, and `canViewLastSeen` is always `true`.
- **Side effect:** the device receives `PRESENCE_UPDATE` pushes for `receiverId` (§7.2) until `CHAT_LEAVE`.

#### `CHAT_LEAVE`
- **Input:** the same fields and rules as `CHAT_JOIN`.
- **Reply:** none. Invalid input is dropped silently.
- **Side effect:** the presence subscription is removed.

#### `CHAT_TYPING_START`
- **Input:** `{ "chatId", "chatType", "receiverId"?, "messageType"? }`.
  - `messageType` defaults to `text`.
  - Allowed `messageType` values: `text`, `image`, `video`, `audio`, `document`, `voice`, `location`, `camera_video`, `call`.
  - `DIRECT` requires `receiverId`. `GROUP` uses `chatId` as the group id (no `receiverId`).
- **Reply:** none. Invalid input is dropped silently.
- **Push:** `CHAT_TYPING_START` `{ chatId, senderId, chatType, messageType }` — for `DIRECT`, to the receiver's sessions; for `GROUP`, to every active member except the sender (§7.3).

#### `CHAT_TYPING_END`
- **Input:** `{ "chatId", "chatType", "receiverId"? }`.
- **Reply:** none.
- **Push:** `CHAT_TYPING_END` to the receiver's sessions.

### 6.5 Direct messages (end-to-end encrypted)

#### `DIRECT_MESSAGE_SEND`
- **Input:**
  ```json
  {
    "messageId": "<UUIDv7, client-generated>",
    "messageType": "text|image|video|audio|document|voice|location|camera_video|call",
    "replyToMessageId": "<UUIDv7, optional>",
    "isForward": false,
    "chatId": "",
    "timestamp": 1700000000000,
    "receiverUserId": "<UUIDv7>",
    "envelopes": [{ "isSenderCompanion": false, "deviceId": "<UUIDv7>", "ciphertext": "<base64, ≤ 65536>" }]
  }
  ```
- **Validation:**
  - `envelopes` has 1–5 entries;
  - `timestamp` ≠ 0;
  - IDs are UUIDv7;
  - `ciphertext` is base64.
- **Processing order:**
  1. The server message id and timestamp are fixed per (sender, client `messageId`), so a resend reuses them.
  2. Block check.
  3. **All target rows are persisted.**
  4. Reply.
  5. Pushes (each carries `deviceEventSeq`).
- **Reply:** `DIRECT_MESSAGE_SEND_RESPONSE` `{ "chatId", "messageId": "<server id>", "clientMessageId", "canSeen": true }`. If the receiver has blocked the sender, the reply is identical but with `canSeen: false`, and nothing is delivered to the receiver.
- **Push:**
  - `DIRECT_MESSAGE_DELIVERED` to each receiver device;
  - `DIRECT_MESSAGE_SYNC` to the sender's companion devices (§7.1).
- **Errors:** a persistence failure returns `INTERNAL_SERVER_ERROR` with no reply. It is safe to resend with the same `messageId`.

#### `EDIT_DIRECT_MESSAGE`
- **Input:** `{ "messageId", "chatId", "receiverUserId", "envelopes": [1..5]{ isSenderCompanion, deviceId, ciphertext } }`.
- **Reply:** `EDIT_DIRECT_MESSAGE_RESPONSE` `{ "chatId", "messageId" }`.
- **Push:**
  - `EDIT_DIRECT_MESSAGE` to receiver devices (not sent if the receiver has blocked the sender);
  - `EDIT_DIRECT_MESSAGE_SYNC` to own other devices.

### 6.6 Receipts

#### `DIRECT_MESSAGE_DELIVERED_ACK`
- **Input:** `{ "chatId", "senderId": "<UUIDv7>", "lastDeliveredMsgId": "<UUIDv7>" }`.
- **Reply:** `DIRECT_MESSAGE_DELIVERED_ACK` `{ "chatId", "lastDeliveredMsgId" }`.
- **Push:** only if the delivered cursor advanced, `DIRECT_MESSAGE_DELIVERED_CONFIRM` to the sender's sessions.

#### `DIRECT_MESSAGE_SEEN_ACK`
- **Input:** `{ "chatId", "senderId": "<UUIDv7>", "lastSeenMsgId": "<UUIDv7>" }`.
- **Reply:** `DIRECT_MESSAGE_SEEN_ACK` echo. This frame has `{event, data}` with **no `status` field**.
- **Push:** only if the seen cursor advanced:
  - `DIRECT_MESSAGE_SEEN` to the sender's sessions;
  - `DIRECT_MESSAGE_SEEN_SYNC` to all of the caller's sessions.

### 6.7 Multi-device sync

All of these carry end-to-end encrypted content per target device. Each pushed copy is persisted and replayable (§8).

| Event | Input | Reply | Push to |
|---|---|---|---|
| `DIRECT_MESSAGE_DELETE_FOR_ME_SYNC` | `{ "chatId", "messages": [1..2]{ deviceId, ciphertext } }` | `…_ACK` `{ chatId }` | `DIRECT_MESSAGE_DELETED_FOR_ME` → own other devices |
| `DIRECT_MESSAGE_DELETE_FOR_EVERYONE_SYNC` | `{ "chatId", "receiverId", "messages": [1..5]{ deviceId, isSenderCompanion, ciphertext } }` | `…_ACK` `{ chatId }` | `DIRECT_MESSAGE_DELETED_FOR_EVERYONE` → receiver devices + own other devices |
| `DIRECT_MESSAGE_CLEAR_SYNC` | `{ chatId (required) }`. `DeleteChatState` on message-state runs first (failure ⇒ `INTERNAL_SERVER_ERROR`), then the server resolves the caller's other devices; none ⇒ ACK only, nothing stored or emitted | `…_ACK` `{}` | `DIRECT_MESSAGE_CLEAR_SYNC` → own other devices |
| `DIRECT_MESSAGE_DELETE_CHAT_SYNC` | `{ chatId (required) }`. `DeleteChatState` on message-state runs first (failure ⇒ `INTERNAL_SERVER_ERROR`), then the server resolves the caller's other devices; none ⇒ ACK only, nothing stored or emitted | `…_ACK` `{}` | `DIRECT_MESSAGE_CHAT_DELETED` → own other devices |
| `PIN_CHAT_SYNC` | `{ chatId, pinned }` → `SetChatPinned` | none (origin gets fan-out) | `PIN_CHAT_SYNC` `{ chatId, pinned, deviceId }` → all own devices |
| `ARCHIVE_CHAT_SYNC` | `{ chatId, archived }` → `SetChatArchived` | none (origin gets fan-out) | `ARCHIVE_CHAT_SYNC` `{ chatId, archived, deviceId }` → all own devices |
| `chat:folder:sync` | top-level array `[1..2]{ deviceId, ciphertext }` | `chat:folder:sync:ack` `{}` | `chat:folder:sync` → own other devices |
| `chat:lock:state` | top-level array `[1..2]{ deviceId, ciphertext }` (**mobile only**; web → `ACCESS_DENIED`) | `chat:lock:state:ack` `{}` | `chat:lock:state:sync` → own other devices |

### 6.8 New-device bootstrap (web device ← primary mobile device)

In the code, "admin" means the `user.mobile` role, and it is the primary device that sends history.

```mermaid
sequenceDiagram
    participant W as New web device
    participant GW as Gateway
    participant P as Primary mobile device
    W->>GW: sync:device:request_bootstrap
    GW-->>W: sync:device:bootstrap:started
    GW->>P: sync:device:bootstrap:requested
    P->>GW: sync:device:bootstrap:accepted {sessionId, targetDeviceId, chatsCount}
    GW-->>P: sync:device:bootstrap:start_transfer
    GW->>W: sync:device:bootstrap:accepted
    loop each batch
        P->>GW: sync:device:bootstrap:batch
        GW-->>P: sync:device:bootstrap:batch:ack
        GW->>W: sync:device:bootstrap:batch:ack
        W->>GW: sync:device:bootstrap:get:conversions {sessionId, batchIndex}
        GW-->>W: sync:device:bootstrap:get:conversions:ack
    end
    W->>GW: sync:device:bootstrap:completed
```

| Event (sender) | Input | Reply | Errors |
|---|---|---|---|
| `sync:device:request_bootstrap` (web) | none | `sync:device:bootstrap:started` `{ sessionId, status, primaryDeviceId, primaryStatus, nextBatchIndex, bootstrapTimeout }`; push `sync:device:bootstrap:requested` to the primary device | Mobile caller → `sync:error {code:"ADMIN_NOT_ALLOWED"}`; device not allowed → `sync:error {code:"BOOTSTRAP_NOT_ALLOWED"}` |
| `sync:device:bootstrap:accepted` (mobile) | `{ sessionId: UUIDv7, targetDeviceId, chatsCount: int ≥ 0 }` | `sync:device:bootstrap:start_transfer` `{ sessionId, targetDeviceId, status, nextBatchIndex, totalBatches, chatsBatchSize, scope }`; push `sync:device:bootstrap:accepted` to the web device | Undecodable → ignored; invalid / unauthorized → `sync:device:bootstrap:cancelled` `{sessionId}` |
| `sync:device:bootstrap:batch` (mobile) | `{ sessionId, targetDeviceId, batchIndex, clientState? { lockState? } (batchIndex 1 only; lockState optional, non-empty must be standard base64), conversations: [{ conversationId, receiverUserId, receiverDisplayName?, folderIds? (non-empty UUIDv7[]), receiverUnreadMessage ≥ 0, messages: [{ messageId, messageType, messageStatus?: SENT\|DELIVERED\|READ, replyToMessageId?, isForward, isOutgoing, ciphertext, timestamp }] }] }` | `sync:device:bootstrap:batch:ack` `{ sessionId, nextBatchIndex, targetDeviceId, batchIndex, isLastBatch }`; push `…:batch:ack` `{sessionId, batchIndex, isLastBatch}` to the web device | Undecodable → `sync:error`; invalid → `cancelled`; infrastructure failure → `cancelled` + `INTERNAL_SERVER_ERROR` |
| `sync:device:bootstrap:session:info` | `{ deviceId: UUIDv7 }` | same event `{ sessionId, primaryDeviceId, nextBatchIndex, totalBatches, chatsBatchSize, targetDeviceId, status }` | `sync:error` |
| `sync:device:bootstrap:get:conversions` (web) | `{ sessionId, batchIndex ≥ 0 }` | `sync:device:bootstrap:get:conversions:ack` `{ sessionId, batchIndex, conversations, clientState? }` (`clientState` only if mobile sent it on batch 1) | `sync:error` (`INVALID_PAYLOAD…`, `ADMIN_NOT_ALLOWED`) |
| `sync:device:bootstrap:completed` (web) | `{ sessionId }` | none | `sync:error` / `cancelled` |

### 6.9 Calls (WebRTC signaling)

Common rules:
- `callRoomId` must be UUIDv7.
- A missing room, a failed access check or a wrong call status returns **`call:notfound`** `{ "callRoomId" }`, which deliberately hides whether the call exists.

| Event | Input | Reply to caller | Push to others |
|---|---|---|---|
| `call:start` | `{ calleeId: UUIDv7, callType: "VOICE"\|"VIDEO", chatType: "DIRECT"\|"GROUP", envelopes: [1..3]{ receiverDeviceID: UUIDv7, ciphertext } }` | `call:ringing` `{ callRoomId }`. Calling yourself → `BAD_REQUEST`; callee blocked you → `call:busy {calleeId}`; callee privacy refuses → `call:not:allowed {calleeId}` | `call:incoming` → each callee device (persisted; replayed as `call:incoming:offline`); push notification if callee is offline |
| `call:rejected` | `{ callRoomId }` | — | `call:rejected {callRoomId}` → the other party's devices |
| `call:ringing:accepted` | `{ callRoomId }` | — | `call:ringing:accepted {callRoomId}` → caller device |
| `call:accept` | `{ callRoomId }` | `call:accepted` `{ callRoomId, config: { urls: [], credential }, ciphertext?, callerDeviceId? }`. DIRECT: already claimed by this device → `call:already:accepted:by:this:device`; by another device → `call:already:accepted` | `call:accepted` (without ciphertext) → caller device; `call:accepted:by:another:device` → callee's other devices |
| `call:join:with-webrtc` | `{ callRoomId }` | `call:join:with-webrtc:ack` `{ callRoomId, routerRtpCapabilities, sendTransport, recvTransport, existingProducers }` | — |
| `call:connect:webrtc` | `{ callRoomId, transports: [exactly 2]{ transportId, dtlsParameters } }` | `call:connect:webrtc:ack` `{ transports: [{ transportId, connected }] }` | — |
| `call:restart:ice` | `{ callRoomId, transportId }` | `call:restart:ice:ack` `{ success, callRoomId, transportId, iceParameters? }` | — |
| `call:produce` | `{ callRoomId, transportId, kind: "audio"\|"video", rtpParameters }` | `call:produce:ack` `{ producerId }` | `call:new:producer {producerId, kind}` → other members |
| `call:consume` | `{ callRoomId, producerId, rtpCapabilities }` | `call:consume:ack` `{ id, producerId, kind, rtpParameters }` | — |
| `call:set:preferred:layers` | `{ callRoomId, consumerId, spatialLayer (required), temporalLayer? }` | `call:set:preferred:layers:ack` `{ success, spatialLayer, temporalLayer }` | — |
| `call:get:producers` | `{ callRoomId }` | `call:get:producers:ack` `{ producers: [{ producerId, peerId, kind }] }` | — |
| `call:mute:toggle` | `{ callRoomId, producerId, muted: bool (required), kind?: default "audio" }` | `call:mute:toggle:ack` `{ callRoomId, muted }` | `call:muted` / `call:unmuted` `{callRoomId, deviceId, kind}` → other members |
| `call:status` | `{ callRoomId }` (caller or callee only) | `call:status:ack` `{ callType, chatType, status, callerId, calleeId }` | — |
| `call:reconnected` | `{ callRoomId }` | — | `call:reconnected {callRoomId}` → other members |
| `call:leaved` | `{ callRoomId }` | — | `call:ended {callRoomId, userId}`: caller cancelling a ringing call → callee devices; otherwise → remaining members |

Most member-scoped events (`connect`, `restart:ice`, `produce`, `consume`, `set:preferred:layers`, `get:producers`, `mute:toggle`, `leaved`) require the caller to be a member of the call.

---

## 7. Server-Push Events (server → client, not a reply)

All of these are sent on `"message"` with `status: "success"`. The only exception is `auth:access-token:expired`, which uses `"error"`.

Events marked **(persisted)** carry `deviceEventSeq` as their first `data` field and are replayed in `DEVICE_EVENT_BATCH` if the device was offline (§8).

### 7.1 Messaging & multi-device

| Event | `data` | Recipients | Trigger |
|---|---|---|---|
| `DIRECT_MESSAGE_DELIVERED` (persisted) | `deviceEventSeq, messageId, messageType, replyToMessageId?, isForward?, chatId, timestamp, receiverUserId, senderUserId, senderDeviceId, displayName?, ciphertext` | Each receiver device | `DIRECT_MESSAGE_SEND` (not sent if the receiver has blocked the sender) |
| `DIRECT_MESSAGE_SYNC` (persisted) | Same fields as above plus `canSeen` | Sender's other devices | `DIRECT_MESSAGE_SEND` |
| `EDIT_DIRECT_MESSAGE` (persisted) | `deviceEventSeq, messageId, chatId, receiverUserId, senderUserId, senderDeviceId, ciphertext` | Receiver devices | `EDIT_DIRECT_MESSAGE` |
| `EDIT_DIRECT_MESSAGE_SYNC` (persisted) | `deviceEventSeq, messageId, chatId, receiverUserId, senderDeviceId, ciphertext` | Sender's other devices | `EDIT_DIRECT_MESSAGE` |
| `DIRECT_MESSAGE_DELETED_FOR_ME` (persisted) | `deviceEventSeq, chatId, ciphertext, senderDeviceId` | Own other devices | `DIRECT_MESSAGE_DELETE_FOR_ME_SYNC` |
| `DIRECT_MESSAGE_DELETED_FOR_EVERYONE` (persisted) | `deviceEventSeq, chatId, ciphertext, senderId, senderDeviceId` | Receiver devices + own other devices | `DIRECT_MESSAGE_DELETE_FOR_EVERYONE_SYNC` |
| `DIRECT_MESSAGE_CLEAR_SYNC` (persisted) | `deviceEventSeq, chatId` | Own other devices | `DIRECT_MESSAGE_CLEAR_SYNC` |
| `DIRECT_MESSAGE_CHAT_DELETED` (persisted) | `deviceEventSeq, chatId` | Own other devices | `DIRECT_MESSAGE_DELETE_CHAT_SYNC` |
| `PIN_CHAT_SYNC` (live) | `chatId, pinned, deviceId` | All own devices (incl. origin) | `PIN_CHAT_SYNC` — not DeviceEventStore; offline via `chatStates.pinned` |
| `ARCHIVE_CHAT_SYNC` (live) | `chatId, archived, deviceId` | All own devices (incl. origin) | `ARCHIVE_CHAT_SYNC` — not DeviceEventStore; offline via `chatStates.archived` |
| `chat:folder:sync` (persisted) | `deviceEventSeq, senderDeviceId, ciphertext` | Own other devices | `chat:folder:sync` |
| `chat:lock:state:sync` (persisted) | `deviceEventSeq, senderDeviceId, ciphertext` | Own other devices | `chat:lock:state` |
| `DIRECT_MESSAGE_DELIVERED_CONFIRM` | `chatId, lastDeliveredMsgId` | Original sender's sessions | `DIRECT_MESSAGE_DELIVERED_ACK` (cursor advanced) |
| `DIRECT_MESSAGE_SEEN` | `chatId, lastSeenMsgId` | Original sender's sessions | `DIRECT_MESSAGE_SEEN_ACK` (cursor advanced) |
| `DIRECT_MESSAGE_SEEN_SYNC` | `chatId, lastSeenMsgId, deviceId` (the acking device) | All of the acking user's sessions | `DIRECT_MESSAGE_SEEN_ACK` (cursor advanced) |
| `CHAT_TYPING_START` | `chatId, senderId, chatType, messageType` | DIRECT: receiver's sessions; GROUP: other members' sessions | `CHAT_TYPING_START` |
| `CHAT_TYPING_END` | `chatId, senderId` | Receiver's sessions | `CHAT_TYPING_END` |

### 7.2 Account, contacts, devices & presence

These events are triggered by platform events from Kafka or NATS.

| Event | `data` | Recipients | Trigger |
|---|---|---|---|
| `SESSION_LOGOUT` (persisted) | `deviceEventSeq` | Each logged-out device | Kafka `user.sessions.logout_requested` (legacy `devices[]`) or `user-auth.events` / `user.session.logout_requested` (outbox `deviceId`). The client must sign out that device. |
| `user:sync:contacts` (persisted) | `deviceEventSeq, contacts: [{ contactUserId, directChatId, contactPhone, contactDisplayName }], removeContacts: [userId], changeType` | User's devices except the one that made the change | Kafka `user-contacts-updated` |
| `user:update:devices` | `userId` | Owner's sessions and devices that subscribed to the owner's presence | Kafka `user.devices.changed`, or after `SESSION_LOGOUT`. The client should re-query devices. |
| `DEVICE_OPK_LOW` | `remaining: "LOW"` | That device | Kafka `key_bundle.opk.low`. The client should upload new one-time prekeys. |
| `USER_BLOCKED` | `blockedId, blockerId` | Blocker's sessions | Kafka `user-blocking-events` (`UserBlocked`) |
| `user:presence:update` | `userId` (the blocker), `presence: { status: "OFFLINE", lastSeenAt: 0, onlineDevices: 0 }` | Blocked user's sessions | Same `UserBlocked` event |
| `USER_UNBLOCKED` | `blockedId, blockerId, unblockedAt` (RFC3339 or null) | Blocker's sessions | Kafka `user-blocking-events` (`UserUnblocked`) |
| `user:update:profile` | `userId` | Owner's sessions | Kafka `user-account-settings-updated` (`UserProfileUpdated`) |
| `user:update:profile:picture` | `userId, profilePicture: "updated" \| "deleted"` | Owner's sessions; contacts as allowed by profile-photo visibility (everyone / contacts / nobody) | Kafka `user.profile-picture.events` |
| `PRESENCE_UPDATE` | `userId, status: "ONLINE" \| "OFFLINE", lastSeenAt` | Devices that `CHAT_JOIN`ed a chat with that user | NATS `presence.user` |

### 7.3 Groups

`group:state:changed` has `data: { action, data }`. It is triggered by Kafka `group.events`.

| `action` | Inner `data` | Recipients |
|---|---|---|
| `group.created` | `description, groupId, maxMembers, memberIds, membersCount, name, ownerId, version` | All members |
| `group.updated` | `description, groupId, name, version` | All members |
| `group.settings_updated` | `addOtherMembers, editGroupSettings, groupId, inviteViaLink, joinPolicy, sendNewMessages, version` | All members |
| `group.you_were_added` | `groupId, version` | Added users |
| `group.member_added` | `groupId, userIds, version` | Other members |
| `group.you_were_removed` | `groupId` | Removed user |
| `group.member_removed` | `groupId, userId, version` | Other members |
| `group.you_left` | `groupId` | Leaving user |
| `group.member_left` | `groupId, userId, version` | Other members |
| `group.your_role_changed` | `groupId, fromRole, toRole, version` | Affected user |
| `group.member_role_changed` | `groupId, userId, fromRole, toRole, version` | Other members |
| `group.you_became_owner` | `groupId, version` | New owner |
| `group.ownership_transferred` | `groupId, newOwnerId, previousOwnerId, version` | Other members |
| `group.deleted` | `deletedBy, groupId, version` | All members |

### 7.4 Calls

| Event | `data` | Recipients | Trigger |
|---|---|---|---|
| `call:incoming` (persisted; replayed as `call:incoming:offline`) | `deviceEventSeq, callRoomId, callerId, callerDeviceId, callerDisplayName, callType, ciphertext, timestamp` | Each callee device | `call:start` |
| `call:accepted` | `callRoomId, config: { urls, credential }` | Caller device | Callee's `call:accept` |
| `call:accepted:by:another:device` | `callRoomId` | Callee's other devices | DIRECT `call:accept` |
| `call:ringing:accepted` | `callRoomId` | Caller device | `call:ringing:accepted` |
| `call:rejected` | `callRoomId` | Callee rejects → caller device + callee's other devices; caller sends it → all callee devices | `call:rejected` |
| `call:ended` | `callRoomId, userId` (who left) | Callee devices (caller cancelled while ringing) or remaining members | `call:leaved` |
| `call:reconnected` | `callRoomId` | Other members | `call:reconnected` |
| `call:new:producer` | `producerId, kind` | Other members | `call:produce` |
| `call:muted` / `call:unmuted` | `callRoomId, deviceId, kind` | Other members | `call:mute:toggle` |
| `call:peer:connection:quality` | `callRoomId, deviceId, status: "poor" \| "good"` | Other members | Media service quality events (NATS `media.events.>`) |

### 7.5 Bootstrap sync & session

| Event | `data` | Recipients | Trigger |
|---|---|---|---|
| `sync:device:bootstrap:requested` | `sessionId, targetDeviceId, status, nextBatchIndex, timestamp, scope: { mode: "recent_per_chat", lastMessageCount }` | Primary (mobile) device | Web `sync:device:request_bootstrap` |
| `sync:device:bootstrap:accepted` | `sessionId, primaryDeviceId, nextBatchIndex, totalBatches, estimatedDuration` | Web device | Primary's `accepted` |
| `sync:device:bootstrap:batch:ack` | `sessionId, batchIndex, isLastBatch` | Web device | Primary's `batch` |
| `sync:device:bootstrap:cancelled` | `sessionId` | Web device (and/or caller) | Failed or unauthorized bootstrap step |
| `auth:access-token:expired` (status `error`) | `code: "ACCESS_TOKEN_EXPIRED", message` | That socket | Any inbound event once the token has expired (§4.2) |

---

## 8. Offline Replay — `DEVICE_EVENT_BATCH`

Sent to the requesting socket:
- after `IDENTIFY`, only if stored events exist after the client's `lastDeviceEventSeq`;
- as the reply to `DEVICE_SYNC_NEXT`, always.

```json
{
  "event": "DEVICE_EVENT_BATCH",
  "status": "success",
  "data": {
    "events": [
      { "event": "DIRECT_MESSAGE_DELIVERED", "status": "success", "data": { "deviceEventSeq": 42, "...": "..." } }
    ],
    "nextSeq": 42,
    "hasMore": true
  }
}
```

How replay works:
- Each item in `events` is a **complete envelope, identical to the realtime frame** of that event. Clients can reuse their realtime handlers.
- Replayable events:
  - `DIRECT_MESSAGE_DELIVERED`, `DIRECT_MESSAGE_SYNC`
  - `EDIT_DIRECT_MESSAGE`, `EDIT_DIRECT_MESSAGE_SYNC`
  - `DIRECT_MESSAGE_CLEAR_SYNC`, `DIRECT_MESSAGE_CHAT_DELETED`
  - `DIRECT_MESSAGE_DELETED_FOR_ME`, `DIRECT_MESSAGE_DELETED_FOR_EVERYONE`
  - `chat:folder:sync`, `chat:lock:state:sync` (plus any remaining pre-cutover `PIN_CHAT_SYNC` / `ARCHIVE_CHAT_SYNC` ciphertext rows)
  - `SESSION_LOGOUT`, `user:sync:contacts`, `call:incoming:offline`
- Page size and `hasMore` are decided by the DeviceEventStore.
- While `hasMore` is true, send `DEVICE_SYNC_NEXT { lastDeviceEventSeq: nextSeq }`.
- Rows that cannot be decoded are skipped, but `nextSeq` still advances past them.
- The client should track the highest `deviceEventSeq` it has applied, from both realtime and replayed events, and send it as `lastDeviceEventSeq` on the next `IDENTIFY`.

---

## 9. Error Reference (all layers)

| Layer | Error | Representation |
|---|---|---|
| HTTP | Unknown path | `404` (`http.ServeMux` default) |
| HTTP | — | No `4xx`/`5xx` is emitted by application code; `/health` always returns `200` |
| Socket.IO handshake | Invalid / missing identity headers, stale registration | Silent server-side disconnect |
| Socket.IO events | `BAD_REQUEST`, `ACCESS_DENIED`, `NOT_FOUND`, `INTERNAL_SERVER_ERROR`, `auth:access-token:expired` | Envelope on `"message"`: `{event, status:"error", data:{code, message}}` (§4.3) |
| Socket.IO events | Bootstrap sync failure | `sync:error` `{code}` or `sync:device:bootstrap:cancelled` `{sessionId}` |
| Socket.IO events | Call not accessible | `call:notfound` `{callRoomId}` |
| Socket.IO events | Group miss (unknown / non-member / no `group_state`) | `group:notfound` `{groupId}` (status `success`; reply to caller, not fan-out) |
| Socket.IO events | Group message delete — not owner | `ACCESS_DENIED` (any body in the batch; nothing is deleted). |
| Socket.IO events | Group message delete — miss / not a body | `group:message:notfound` `{groupId, targetMessageIds}` (status `success`; the ids that were not deleted). Success ack `{groupId, targetMessageIds}` is only emitted when every target was deleted. |
| Socket.IO events | Group message delete-for-me (`group:delete:message:me`) | No owner error and no miss: unknown / foreign / control-row ids are still hidden and returned on `group:delete:message:me:ack`. Only a bad payload (`BAD_REQUEST`) or infra (`INTERNAL_SERVER_ERROR`) fails. |
| Socket.IO events | Group message edit (`group:edit:message`) | Not owner → `ACCESS_DENIED`. Unknown original → `group:message:notfound` `{groupId, targetMessageIds:[id]}`. Stale fence → `group:fence:mismatch` (with `clientMessageId`). No `group_state` → `group:notfound`. Control-row target → `BAD_REQUEST`. |
| Socket.IO events | Group clear chat for me (`group:clear:chat`) | No owner error and no miss: any valid `groupId` stores the watermark and returns `group:clear:chat:ack`. Only a bad payload (`BAD_REQUEST`) or infra (`INTERNAL_SERVER_ERROR`) fails. |
| Socket.IO events | Group read mark (`group:read:mark`) | No owner error and no miss: any valid `{groupId, lastReadMessageId}` stores/echoes the watermark; when the mark took, `group:read:mark:sync` is pushed to the user's sessions. Only a bad payload (`BAD_REQUEST`) or infra (`INTERNAL_SERVER_ERROR`) fails. |
| Socket.IO events | Group unread badge (`group:unread:get`) | No enumeration and no partial failure: groups the caller is not an active member of are simply absent from `items`, so a removed member sees no badge and cannot probe group activity. Only a bad payload (`BAD_REQUEST`) or infra (`INTERNAL_SERVER_ERROR`) fails. |
| Socket.IO events | Group history page (`group:messages:list`) | No enumeration: a removed member and a missing group both get `group:notfound`. The page is join/clear/hide/delete filtered in GMS; a read mark does not hide unread rows. Only a bad payload (`BAD_REQUEST`) or infra (`INTERNAL_SERVER_ERROR`) fails. |
| Socket.IO events | Group write fence mismatch / gone | `group:fence:mismatch` `{groupId, clientMessageId, epoch, participantHash, deviceHash, userIds}` (status `success`; reply to caller, not fan-out). Also the reply to `group:keys:put`, with fence fields only — `clientMessageId` is send-only. |
| Socket.IO events | Rate limited | Raw event `rate_limit_exceeded` `{event, limited_by, retry_after}`; ack `{error:"rate_limited", retry_after}` |
| Socket.IO events | Lane overflow | ack `{error:"overloaded", retry_after:1}` |
| Socket.IO events | Invalid session during an event | Silent disconnect |
