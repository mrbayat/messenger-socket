# Architecture — `socket-gateway-service` (Messenger WebSocket API Gateway)

> Audience: technical stakeholders / client.
> This document is derived **strictly from the source code** of this service. Where a fact could not be determined from the code, it is listed under **Open Questions / TODO** rather than guessed.
> The HTTP surface (health endpoint + Socket.IO handshake endpoint) is specified in [`REST_API.md`](REST_API.md).

---

## 1. Service Overview

**Service name:** `socket-gateway-service` (Go module name, `identity.service_name` in `config/config.*.yaml`, and the compiled binary in the Docker image).

**Core responsibility:** This service is the **real-time Socket.IO API gateway** of the messenger platform. It terminates persistent client socket connections (web and mobile devices), trusts the identity headers injected by the upstream API gateway at connect time, and brokers all real-time traffic: direct messages (E2E-encrypted, per-device ciphertexts), delivery/seen receipts, typing indicators, presence, multi-device sync (delete/clear/pin/archive), device bootstrap sync for new web clients, offline event replay, and WebRTC voice/video call signaling. It does **not** own business data; it orchestrates downstream microservices over gRPC, reacts to platform events over Kafka and NATS, and persists a per-device event stream (in an external store) for offline recovery.

**Role within the overall system:** It is the single real-time edge for client devices. It provides:
- (a) a Socket.IO event surface for clients;
- (b) fan-out of server-side events (received over Kafka / NATS) to the correct user / device sockets, across gateway nodes, via the **directed-routing** subsystem (§6);
- (c) a durable per-device event substrate (gRPC `AppendBatch` → external DeviceEventStore, then emit with the store-assigned seq) enabling offline replay via gRPC `LoadBatch`;
- (d) a signaling plane for WebRTC calls fronting a media (SFU) service.

**Contents:**

| § | Topic | § | Topic |
|---|---|---|---|
| 1.1 | Key capabilities at a glance | 7 | Data model |
| 2 | Tech stack | 8 | Configuration |
| 3 | Folder structure | 9 | Authentication & security |
| 4 | Inbound APIs, request pipeline, event catalogue | 10 | Architecture diagram |
| 5 | Outbound communication | 11 | Build, deployment & operations |
| 6 | Directed routing (cross-node delivery) | 12 | Key end-to-end flows (sequence diagrams) |
| | | 13 | Reliability & failure handling |
| | | 14 | Scalability & performance design |
| | | 15 | Observability |
| | | 16 | Open questions / TODO |

### 1.1 Key Capabilities at a Glance

Each capability below is implemented in this repository; the section reference points to the details.

| Capability | What it gives | Where |
|---|---|---|
| **Horizontally scalable directed routing** | Any node can deliver to any user, device or socket on any other node. A shared registry and per-node, per-shard Redis pub/sub inboxes replace room broadcast, so a node only receives traffic for its own sockets. | §6 |
| **Self-healing node membership** | Node leases with incarnation tokens, automatic re-assert after a lease gap, and a fenced reaper that cleans up crashed nodes' registrations. Epoch fencing stops a stale writer from overwriting a newer connection. | §6.2, §13 |
| **Durable, replayable per-device event stream** | Every multi-device event is persisted (`AppendBatch`) **before** it is acknowledged or emitted, carrying a store-assigned `deviceEventSeq`. Offline devices catch up with paginated `LoadBatch` replay, and idempotency keys make client resends safe. | §7.1, §12.2 |
| **Strict per-socket event ordering** | A patched Socket.IO router feeds each socket's events into five FIFO lanes (presence / chat / receipt / call / default). Ordering within a lane holds even though the library dispatches each packet on its own goroutine, and a slow call event cannot stall chat traffic. | §4.6, §14 |
| **End-to-end encryption friendly** | Messages, edits, deletes and call offers carry per-device ciphertext envelopes. The gateway fans out ciphertext and never decrypts it. | §9 |
| **Multi-device experience** | Sender-companion sync of messages, edits, deletes, clear, pin and archive; delivered/seen receipts synced across own devices; device lists and live device-change notifications. | §4.3 |
| **New-device bootstrap** | A new web device can pull recent conversation history from the user's primary mobile device, relayed and batched through the gateway with session state in Redis. | §4.3 |
| **WebRTC call signaling** | Full SFU signaling (transports, produce/consume, ICE restart, preferred spatial/temporal layers, mute, reconnect, status). DIRECT calls are claimed atomically by the first accepting device, TURN credentials are fetched per accept, offline callees get a persisted `call:incoming` row and a push, and peer connection quality comes from media events. | §4.3, §12.4 |
| **Privacy-aware presence** | Presence queries honour last-seen privacy and blocks. Chat-scoped presence subscriptions (`presence:subs`) push `PRESENCE_UPDATE` only to devices that have the chat open, and app foreground/background state controls online visibility. | §4.3, §4.5 |
| **Two-tier distributed rate limiting** | Per-event category rules, with a per-user bucket then a per-IP bucket. A Redis Lua token bucket hands out tokens in batches to an in-memory lease cache, so most checks never touch Redis. It fails open on Redis errors, and startup fails if any event has no rule. | §4.6, §14 |
| **Resilient downstream calls** | Per-peer circuit breaker, then retry that only replays non-idempotent RPCs on `UNAVAILABLE`, then API-key auth. Degraded-mode fallbacks (empty device lists, hidden presence, fail-open block checks) keep the realtime path responsive. | §5.1, §13 |
| **Secure-by-default request pipeline** | Connect-time header authentication, per-event token-expiry enforcement with a grace window and in-band refresh (`auth:access-token:resume`), `NOT_FOUND` for unknown events, and panic guards around every middleware, listener and lane. | §4.2, §9 |
| **Fail-fast, secret-safe configuration** | YAML plus Vault secrets, with every problem collected in one validation report at boot. The Vault token is revoked after loading, and `cmd/configcheck` prints the effective config with secrets masked. | §8 |
| **Full OpenTelemetry instrumentation** | Traces, metrics and logs over OTLP, covering HTTP, gRPC, Redis, Kafka, NATS, async tasks, socket connections/events, lanes and the notification buffer. | §15 |
| **Graceful lifecycle** | Ordered startup health checks, an errgroup-supervised runtime, ordered shutdown with a 30s bound, and distinct exit codes. | §11 |

---

## 2. Tech Stack

| Category | Technology | Version (from `go.mod`) |
|---|---|---|
| Language | Go | `go 1.25.0` (toolchain `go1.25.2`) |
| Real-time transport | Socket.IO / Engine.IO (Go port) — `zishang520/socket.io/v2`, `zishang520/engine.io/v2` | `v2.5.0` — socket.io is **replaced** by a vendored, patched copy in `third_party/socket.io` (adds a per-socket event router for ordered lanes; see `third_party/socket.io/PATCHES.md`) |
| Message broker | Apache Kafka via `IBM/sarama` (+ `xdg-go/scram` for SCRAM auth) | `v1.60.0` / `v1.2.0` |
| Messaging (presence / media events) | NATS — `nats-io/nats.go` (core NATS, no JetStream) | `v1.52.0` |
| Cache / registry / pub-sub | Redis-protocol store — `redis/go-redis/v9` | `v9.21.0` |
| Inter-service RPC | gRPC — `google.golang.org/grpc`, `google.golang.org/protobuf` | `v1.82.1` / `v1.36.11` |
| JWT (access-token resume only) | `golang-jwt/jwt/v5` (HS256) | `v5.3.0` |
| Configuration | YAML (`gopkg.in/yaml.v3`) + secrets via `matfagroup/confkit` (Vault) | `v3.0.1` / `v1.1.0` |
| Observability | `matfagroup/otelkit` (OpenTelemetry traces, metrics, logs over OTLP/gRPC; `slog` bridged to OTel) | `v1.1.0` |
| Dependency injection | Google Wire (`wire_gen.go` is hand-maintained, see its header) | `v0.7.0` |
| IDs | `google/uuid` (UUIDv7) | `v1.6.0` |
| Concurrency utilities | `golang.org/x/sync` (errgroup) | `v0.22.0` |
| Tests | `stretchr/testify`, `alicebob/miniredis/v2` | `v1.11.1` / `v2.38.0` |

**Architecture style:** Clean Architecture / Onion (domain ← application ← infrastructure / interfaces), with Wire-based DI in the composition root (`cmd/gateway`).

---

## 3. Folder Structure

```
.
├── cmd/
│   ├── gateway/                  # Composition root: main.go, boot.go (config), app.go (lifecycle), providers.go, wire.go, wire_gen.go
│   └── configcheck/              # Utility binary: loads config exactly like the gateway and prints it (secrets masked)
├── config/                       # config.{local,develop,qa}.yaml — non-secret configuration selected by APP_ENV
├── internal/
│   ├── domain/                   # Pure business types & contracts (event names, topics, chat, call, presence, routing, ratelimit, response, ...)
│   ├── config/                   # YAML + Vault secrets loading/validation (confkit) → mapped to infrastructure/config.Config
│   ├── application/
│   │   ├── port/                 # Interface "ports" (Cache, gRPC clients, publishers, ...)
│   │   ├── service/              # Application services (DIRECT_MESSAGE_SEND validator, fan-out, device events, notifications, bootstrap sync, ...)
│   │   ├── usecase/              # Socket use cases: appstate, chatjoin, chatleave, chattypingstart/end, disconnect, heartbeat,
│   │   │                         #   resumeaccesstoken, userpresencecontacts, userpresenceupdate
│   │   ├── messaging/            # Kafka & NATS consumer handlers (one package per topic/subject)
│   │   ├── routing/              # Directed routing: dispatcher facade, ports, session table, use cases (deliver, dispatch, register, deregister, reap)
│   │   ├── ratelimit/            # Rate-limit decision service
│   │   ├── socketsession/        # In-memory per-socket session store, header-based session builder, auth validator
│   │   ├── cache/keys/           # Redis key-schema builders
│   │   └── response/             # Standard {event, status, data} envelope builders
│   ├── infrastructure/           # Adapters implementing the ports
│   │   ├── socketio/             #   HTTP server + Socket.IO server (server.go); deferrednoop stubs
│   │   ├── routing/              #   module, dragonfly (registry/lease Lua), pubsub (inbox transport), heartbeat, epoch,
│   │   │                         #   identity, localdispatch, dedup, resolver, missreporter, metrics, logadapter
│   │   ├── messaging/kafka/      #   Async producer, sync producer, consumer-group runner, notification buffer
│   │   ├── messaging/nats/       #   NATS client, publisher, queue-subscribe runner
│   │   ├── cache/redis/          #   Redis client (Cache port)
│   │   ├── grpc/                 #   client/, gen/ (protoc output), manager/, interceptor/, retry/, breaker/, resilience/, method/
│   │   ├── ratelimit/            #   Redis Lua token bucket + in-memory lease cache (tiered user/IP)
│   │   ├── jwt/                  #   HS256 mobile access-token verifier
│   │   ├── notification/push/    #   Push provider (placeholder)
│   │   ├── async/                #   Bounded fire-and-forget worker pool
│   │   ├── config/               #   Runtime config structs consumed by adapters
│   │   └── uuid/                 #   UUIDv7 generator
│   └── interfaces/socketio/      # Inbound edge
│       ├── handler/              #   Per-event handlers + installer (registrar.go), lanes, panic guard
│       ├── hello/                #   Connect hook (header auth + routing registration)
│       ├── identify/             #   IDENTIFY handler
│       ├── lanes/                #   Per-socket ordered event lanes
│       └── ratelimit/            #   Per-event rate-limit middleware
├── proto/                        # .proto definitions for the 7 downstream gRPC services
├── third_party/socket.io/        # Vendored + patched zishang520/socket.io v2.5.0 (go.mod replace)
├── bench/                        # Benchmarks
├── devops/                       # Dockerfile, docker-compose (develop / qa), GitLab CI pipelines
├── docs/                         # Supplementary design / frontend docs (incl. docs/environment.md)
├── Makefile, run.local.sh, go.mod
```

**Architectural layering (dependency direction is inward):**
- **`domain/`** — framework-free types and contracts. Inbound payloads validate themselves (`payload.Validate()`), built from the shared field checks in `domain/validate` (required, UUIDv7, per-device ciphertext lists).
- **`application/`** — use-case orchestration, services, ports (interfaces).
- **`infrastructure/`** — concrete adapters (Socket.IO, Redis, Kafka, NATS, gRPC, JWT) implementing application ports.
- **`interfaces/`** — inbound transport edge (Socket.IO middlewares and handlers) translating wire events into use-case calls.
- **`cmd/gateway/`** — composition root: loads config, starts OpenTelemetry, builds the graph via Wire, runs startup health checks, runs components, manages graceful shutdown.

---

## 4. Inbound APIs & Interfaces

The only HTTP routes are `GET /health` and the Socket.IO endpoint (see [`REST_API.md`](REST_API.md)). There is no REST business API, no GraphQL and no inbound gRPC server. The business surface is **Socket.IO events**, plus **Kafka** and **NATS** consumers.

### 4.1 Wire model

- Transport: **Socket.IO v4 protocol over Engine.IO**. With `socketio.websocket_only: true` (all shipped YAML files) only the `websocket` transport is enabled.
- **Server → client** frames are emitted on the fixed Socket.IO event **`"message"`** (`event.MessageChannel`). The payload is the envelope `{ "event": <NAME>, "status": "success"|"error"|"warning"|"info", "data": {...} }` (`data` omitted when empty).
- **Client → server** frames use the real event name as the Socket.IO event name (e.g. `IDENTIFY`, `DIRECT_MESSAGE_SEND`).
- Standard error envelopes (`application/service/socketerror`) have `status:"error"` and `data:{code, message}`:

| Event | When |
|---|---|
| `BAD_REQUEST` | Invalid payload (per handler) |
| `ACCESS_DENIED` | `auth:access-token:resume` failure, `GET_MY_FULL_DEVICES` / `chat:lock:state` from a non-mobile role |
| `NOT_FOUND` | Inbound event name not registered |
| `INTERNAL_SERVER_ERROR` | Handler / middleware panic or infrastructure failure |
| `auth:access-token:expired` (`code: ACCESS_TOKEN_EXPIRED`) | Per-event auth guard found an expired access token |

- Non-envelope replies:
  - Rate limiting emits the raw Socket.IO event `rate_limit_exceeded` with `{event, limited_by: "user"|"ip", retry_after}` (not on `"message"`). If the event carried an ack callback, it is answered with `{error:"rate_limited", retry_after}`.
  - Lane overflow answers the ack callback (if any) with `{error:"overloaded", retry_after:1}`.
  - Bootstrap-sync errors use `sync:error` with `{code}`.

### 4.2 Connection lifecycle & authentication

Installed per connection by `interfaces/socketio/handler/registrar.go` (`Install`), in this order:

| Step | Mechanism | Behaviour |
|---|---|---|
| 1. Lanes | `s.SetEventRouter` (patched library) | Per-socket ordered lanes are attached first, gated until setup completes (only when `socketio.lanes.enabled`, default true). |
| 2. Connect auth | `hello.OnConnect` | Builds the session **only from handshake headers** injected by the upstream gateway (`X-User-Id`, `X-Device-Id`, `X-User-Role`, `X-Platform-Id`, `X-User-Display-Name`, `X-Real-Ip`, `X-Token-Expire-Time`). Any missing/invalid header → **silent disconnect**. No Redis read and no JWT verification here. The session is stored in an in-memory map keyed by socket id, then registered in the routing registry (§6.2). |
| 3. Per-event auth guard | `s.Use` | Re-validates the in-memory session before every event (identity + token expiry with `auth.access_token_expiry_grace_period`). Valid → run. Expired within grace → emit `auth:access-token:expired` and still run. Expired past grace → emit `auth:access-token:expired`, disconnect, block. Invalid session → **silent disconnect**, block. Only `auth:access-token:resume` bypasses the guard. |
| 4. Rate limiter | `s.Use` (after auth) | Only when `ratelimit.enabled`. See §4.6. |
| 5. Disconnect hook | `s.On("disconnect")` | Runs `disconnect.Handler` (untrack admin device for mobile roles → deregister routing entry → if the session was active, NATS `presence.device.offline`) **before** deleting the in-memory session. |
| 6. Handlers | `Registrar.Bind` | 52 registrars (`cmd/gateway/providers.go` `provideRegistrars`), each wrapped with panic recovery. |
| 7. Unknown events | `s.OnAny` | Emits `NOT_FOUND` for event names not in the registered set. |

`IDENTIFY` is a normal (auth-guarded) event. It optionally carries `{lastDeviceEventSeq, appState, chatStatesUpdatedAfterMs, groupVersion?}`. It sets the app state, tracks the admin device for mobile roles (`admin:online-device:{userId}`), fetches the user's other devices and chat states in parallel, and replies `IDENTIFY_ACK`. If the app state is active, it publishes NATS `presence.device.online`. It then starts user-cache bootstrap, triggers device-event replay (`DEVICE_EVENT_BATCH` only if there are rows), and asynchronously refreshes the user's groups (`groupVersion` optional TIMEUUID → `GetUserGroupsVersion` then conditional `ListUserGroups` → `group:list:ack`).

`auth:access-token:resume` `{accessToken}` verifies an HS256 JWT (`exp`, `userId`, `deviceId`, `role` required), requires a mobile session whose user/device match the token, and then extends the stored token expiry.

### 4.3 Inbound Socket.IO events (client → server)

All 61 registered events. "Self" = the authenticated session; identity is never read from the payload. Event-name constants live in `internal/domain/event/events.go` (`IDENTIFY`/`IDENTIFY_ACK` are defined in `interfaces/socketio/identify`).

#### Session, presence & devices
| Event | Input | Output |
|---|---|---|
| `IDENTIFY` | `{ lastDeviceEventSeq?, appState?: foreground\|background, chatStatesUpdatedAfterMs?, groupVersion? (TIMEUUID) }` | `IDENTIFY_ACK` `{ profile{id}, config{socket, contacts, chat, call}, devices[], messageStates[] (always empty), chatStates[], chatStatesNextUpdatedAfterMs }`; async `group:list:ack`; possibly `DEVICE_EVENT_BATCH` |
| `auth:access-token:resume` | `{ accessToken }` | No ack on success; `ACCESS_DENIED` on failure (socket kept) |
| `HEARTBEAT` | — | `HEARTBEAT_ACK` `{}`; refreshes routing TTL; NATS `presence.device.heartbeat` if active |
| `app:state` | `{ appState }` | `app:state:ack` `{}`; NATS online/offline on change |
| `user:presence:update` | `{ userId }` (UUIDv7) | `user:presence:update` `{ userId, presence{status, lastSeenAt, onlineDevices} }`. For self: `ONLINE` without calling the resolver |
| `user:presence:contacts` | `{ userIds[] }` (1–20 UUIDv7) | `user:presence:contacts:ack` `{ presences[{userId, presence}] }` |
| `GET_MY_DEVICES` | — | `GET_MY_DEVICES_ACK` `{ devices[] }` (own device excluded) |
| `GET_MY_FULL_DEVICES` | — | `GET_MY_FULL_DEVICES_ACK` `{ devices[{deviceId, displayName?, platform, os, osVersion, screenResolution, appVersion, location, lastActivity}] }` — mobile role only, else `ACCESS_DENIED` |
| `GET_USER_DEVICES` | `{ userId }` (≠ self) | `GET_USER_DEVICES_ACK` `{ devices[] }` |
| `DEVICE_SYNC_NEXT` | `{ lastDeviceEventSeq }` | `DEVICE_EVENT_BATCH` `{ events[], nextSeq, hasMore }` |

#### Group reads / writes

Client implementation order (one file per event): [`group-events/00-overview.md`](group-events/00-overview.md).

| Event | Input | Output |
|---|---|---|
| `group:chat:join` | `{ groupId }` (UUIDv7) | open-group signal (CHAT_JOIN counterpart). Parallel `GetGroupMemberIDs` + `LastSeenVisibilityClosed`; miss → `group:notfound`. No join ack yet. When last-seen is open: async `SubscribeGroup` + `getgroupmembersonline.Execute(viewer, targets)` → `group:members:online` `{ groupId, onlineCount }`; closed last-seen skips that. **No live delivery.** |
| `group:chat:leave` | `{ groupId }` (UUIDv7) | close-group signal (CHAT_LEAVE counterpart). Same parallel roster + last-seen gates as join; miss → `group:notfound`. No leave ack. When last-seen is open: async `UnsubscribeGroup`; closed skips that. **No members-online / no live delivery.** |
| `group:presence:update` (server push) | — | presence.user NATS → for each of the changed user's groups, `RouteToUsers` to `presence:group:subs:{groupId}` (exclude self) with `{ groupId, status }` (`ONLINE`/`OFFLINE`; client +1/−1). |
| `group:fence` | `{ groupId }` (UUIDv7) | `group:fence:ack` `{ groupId, epoch, participantHash (lowercase hex), deviceHash (lowercase hex), userIds[] }`; miss → `group:notfound` `{ groupId }` (status success; unknown group / non-member). Session `userId` + `deviceId` on the GMS call (inbound JSON still `{ groupId }` only); GMS enforces active membership and upserts this session device into `group_devices`. |
| `group:send:message` | `{ groupId, clientMessageId, epoch, participantMobileRevision?, participantWebRevision?, ciphertext (base64), distributions?[{recipientUserId, recipientDeviceId, skdm (base64)}] }` (no inbound `messageType`; send is always body) | `group:send:message:ack` `{ groupId, messageId, clientMessageId, sentAtMs, epoch, userIds[] }` to the originating socket; then `group:receive:message` via RouteToUsers(userIds) (includes sender; skip when userIds empty; `messageType` 1). Miss → `group:notfound`; fence reject → `group:fence:mismatch` (current fence + `clientMessageId`). Session `userId` + `deviceId` only on the GMS call. Offline: list. No DeviceEventStore. |
| `group:keys:get` | `{ queries[1..64]{groupId, senderDeviceId, epoch} }` | `group:keys:get:ack` `{ keys[{groupId, senderDeviceId, epoch, senderUserId, skdm (base64)}] }`. Hits only (omit miss); `keys` never null. Session recipient identity. No membership/fence check. Edit not exposed. |
| `group:keys:put` | `{ groupId, epoch, participantHash (hex), distributions[1..64]{recipientUserId, recipientDeviceId, skdm (base64)} }` | `group:keys:put:ack` `{ groupId, epoch, written }`; miss → `group:notfound`; fence reject → `group:fence:mismatch` (current fence including `deviceHash`, **no** `clientMessageId`). Session `userId` + `deviceId`. Any platform. **No live delivery** — recipients pull via `group:keys:get`. |
| `group:devices:register` | `{ groupId }` (UUIDv7) | `group:devices:register:ack` — same fence JSON as `group:fence:ack` (including `deviceHash`); miss → `group:notfound`; **web only** else `ACCESS_DENIED`. Session `userId` + `deviceId`. **No live delivery.** |
| `group:devices:get` | `{ groupId }` (UUIDv7) | `group:devices:get:ack` `{ groupId, devices[{userId, deviceId}], deviceHash (lowercase hex) }`; miss → `group:notfound`; any member (web and mobile). Session `userId` only. **No live delivery.** |
| `group:delete:message` | `{ groupId (UUIDv7), targetMessageIds[1..30] (TIMEUUID / UUID v1 — send-ack messageIds; deduped, first kept) }` | `group:delete:message:ack` `{ groupId, targetMessageIds, userIds[] }` when every target was deleted; then `group:receive:message` via RouteToUsers(userIds) (one frame per item, `messageType` 2; skip when userIds empty). Any miss / not-a-body → `group:message:notfound` `{ groupId, targetMessageIds }` (no fan-out); any body not owned → `ACCESS_DENIED` for the whole batch, nothing written. No fence. Session `userId` + `deviceId`. Any platform. Offline: list. Deletes a message, not the group (that is group-service). |
| `group:delete:message:me` | `{ groupId (UUIDv7), targetMessageIds[1..15] (TIMEUUID; deduped, first kept) }` | `group:delete:message:me:ack` `{ groupId, targetMessageIds, deviceId }` via RouteToUser to every live session of the session user (includes originator; other members not pushed). Delete-for-me: GMS stores hide rows for the session user only; no owner check, no existence check, no fence, so no `ACCESS_DENIED` / not-found reply. Session `userId` only on the GMS call. Any platform. |
| `group:edit:message` | `{ groupId, targetMessageId (TIMEUUID of the original body), clientMessageId, epoch, participantMobileRevision, participantWebRevision, ciphertext (base64), distributions? }` | `group:edit:message:ack` `{ groupId, messageId (EDIT row), clientMessageId, sentAtMs, epoch, targetMessageId, userIds[] }` to the originating socket; then `group:receive:message` via RouteToUsers(userIds) (includes sender; skip when userIds empty; `messageType` 3). Fence reject → `group:fence:mismatch` (same as send); unknown original → `group:message:notfound` `{ groupId, targetMessageIds:[id] }`; no `group_state` → `group:notfound`; not owner → `ACCESS_DENIED`; control-row target → `BAD_REQUEST`. Session `userId` + `deviceId`. Any platform. Offline: list. |
| `group:clear:chat` | `{ groupId }` (UUIDv7) | `group:clear:chat:ack` `{ groupId, clearedBefore (TIMEUUID), clearedAtMs, deviceId }` via RouteToUser to every live session of the session user (includes originator; other members not pushed). Clear chat for me: GMS mints and stores one forward-only watermark for the session user; no owner, fence, or existence check, so no `ACCESS_DENIED` / not-found reply. Session `userId` only on the GMS call. Any platform. |
| `group:sync` | `{ requestId (UUIDv7), groups[1..N]{ groupId (UUIDv7), lastMessageId? (TIMEUUID or ""), historyVersion?, epoch? } }` (`N` = `group_messaging.max_sync_groups`, default 5; deduped first-seen) | Per group, GMS may stream `group:sync:started` `{ requestId, groupId, historyVersion, resyncRequired, startCursor }` and/or `group:sync:sender-keys` `{ requestId, groupId, keys[] }` before `group:sync:batch` `{ requestId, groupId, items[], nextCursor }` (standard base64 `ciphertext`, no buffering/coalescing). Clean completion ends with one `group:sync:done` `{ requestId, groups[{ groupId, status, hasMore, nextCursor, resyncRequired, historyVersion }] }`; request-level failure → `group:sync:error` `{ requestId, code }` (`TOO_MANY_CONCURRENT_SYNCS`, `TIMEOUT`, `BAD_REQUEST`, `INTERNAL_ERROR`). Originating socket only. **Live delivery: none** (`group:receive:message` remains independent). |

**`group:sync` streaming & concurrency model:**
- **Transport:** Single gRPC Server Streaming call (`SyncGroups`) per request with `x-api-key` attached via `grpc.WithChainStreamInterceptor(interceptor.StreamAPIKey(...))`. Uses `group_messaging.sync_stream_timeout` (default `60s`) instead of the unary `grpc.group_messaging.timeout` (`10s`). Stream oneof payloads: `started`, `sender_keys`, `batch`, `group_status`.
- **Non-blocking lane handoff:** Received on `lanes.Group`; the listener only validates session/payload and reserves a concurrency slot, then hands off the stream to a managed goroutine with `defer recover()` (logs stack, emits `INTERNAL_ERROR` if still connected, and unconditionally releases the slot and stream context) so `lanes.Group` and `event_timeout` (`20s`) are never blocked.
- **Per-socket concurrency:** Bounded by `group_messaging.max_concurrent_syncs_per_socket` (default `5`), tracked independently per socket. A new `group:sync` never cancels prior streams; exceeding the cap immediately returns `group:sync:error` (`TOO_MANY_CONCURRENT_SYNCS`).
- **Disconnect & cancellation:** `disconnecting` and `disconnect` idempotently cancel the socket's `connCtx` and every active stream context. If `EmitLocalChecked` reports `found == false` mid-stream (batch / started / sender-keys), the use case returns `context.Canceled` to abort the GMS stream immediately. Client disconnects suppress both `group:sync:done` and `group:sync:error`; server-side `codes.Canceled` while the socket is still connected maps to `INTERNAL_ERROR`.
- **Rate limiting:** Dedicated token bucket (`ratelimit.group_sync_capacity`, `ratelimit.group_sync_refill_per_sec`, cost `1`), independent of other group events and independent of the per-socket concurrency cap.

#### Chat
| Event | Input | Output |
|---|---|---|
| `CHAT_JOIN` | `{ chatId, chatType: DIRECT\|GROUP\|CHANNEL, receiverId }` (only DIRECT is accepted) | `CHAT_JOIN_ACK` `{ chatId, userId, chatType, devices[], canViewLastSeen }`; subscribes to `presence:subs:{receiverId}`. Self chat: own device excluded from `devices`, `canViewLastSeen=true` |
| `CHAT_LEAVE` | same fields | — (unsubscribes) |
| `CHAT_TYPING_START` | `{ chatId, chatType, receiverId?, messageType? }` | `CHAT_TYPING_START` `{chatId, senderId, chatType, messageType}`: DIRECT → receiver; GROUP → GetGroupMemberIDs(chatId, exclude=sender) then RouteToUsers |
| `CHAT_TYPING_END` | `{ chatId, chatType, receiverId? }` | `CHAT_TYPING_END` `{chatId, senderId}` to receiver |
| `DIRECT_MESSAGE_SEND` | `{ messageId, messageType, replyToMessageId?, isForward?, chatId, timestamp, receiverUserId, envelopes[1..5]{isSenderCompanion, deviceId, ciphertext} }` | `DIRECT_MESSAGE_SEND_RESPONSE` `{ chatId, messageId, clientMessageId, canSeen }`; `DIRECT_MESSAGE_DELIVERED` to receiver devices; `DIRECT_MESSAGE_SYNC` to sender's other devices |
| `EDIT_DIRECT_MESSAGE` | `{ messageId, chatId, receiverUserId, envelopes[1..5] }` | `EDIT_DIRECT_MESSAGE_RESPONSE` `{chatId, messageId}`; `EDIT_DIRECT_MESSAGE` / `EDIT_DIRECT_MESSAGE_SYNC` fan-out |
| `DIRECT_MESSAGE_DELIVERED_ACK` | `{ chatId, senderId, lastDeliveredMsgId }` | echo `{chatId, lastDeliveredMsgId}`; `DIRECT_MESSAGE_DELIVERED_CONFIRM` to sender if the cursor advanced |
| `DIRECT_MESSAGE_SEEN_ACK` | `{ chatId, senderId, lastSeenMsgId }` | echo; `DIRECT_MESSAGE_SEEN` to sender and `DIRECT_MESSAGE_SEEN_SYNC` to own sessions if the cursor advanced |
| `DIRECT_MESSAGE_DELETE_FOR_ME_SYNC` | `{ chatId, messages[1..2]{deviceId, ciphertext} }` | `…_ACK`; `DIRECT_MESSAGE_DELETED_FOR_ME` to own devices |
| `DIRECT_MESSAGE_DELETE_FOR_EVERYONE_SYNC` | `{ chatId, receiverId, messages[1..5]{deviceId, isSenderCompanion, ciphertext} }` | `…_ACK`; `DIRECT_MESSAGE_DELETED_FOR_EVERYONE` |
| `DIRECT_MESSAGE_CLEAR_SYNC` | `{ chatId }`; `DeleteChatState` first, then the user's other devices; none ⇒ ACK only | `…_ACK`; `DIRECT_MESSAGE_CLEAR_SYNC` `{ chatId, deviceEventSeq }` to own devices |
| `DIRECT_MESSAGE_DELETE_CHAT_SYNC` | `{ chatId }`; `DeleteChatState` first, then the user's other devices; none ⇒ ACK only | `…_ACK`; `DIRECT_MESSAGE_CHAT_DELETED` `{ chatId, deviceEventSeq }` |
| `PIN_CHAT_SYNC` / `ARCHIVE_CHAT_SYNC` / `chat:folder:sync` | top-level array `[1..2]` | `…_ACK` / `chat:folder:sync:ack`; same event to own devices |
| `chat:lock:state` | top-level array `[1..2]` (**mobile only**) | `chat:lock:state:ack` `{}`; `chat:lock:state:sync` `{ deviceEventSeq, senderDeviceId, ciphertext }` to own other devices |
| `chat:lock` / `chat:unlock` | `{ chatId }` | `chat:lock:ack` / `chat:unlock:ack` `{ chatId, deviceId }` via RouteToUser to own sessions |

Device-event fan-out (send, edit, delete, clear, pin, archive, folder sync, lock-state sync) is persisted first via `AppendBatch` and each emitted frame carries its `deviceEventSeq` (§7.1).

#### Device bootstrap sync (new web device ← primary mobile device)

Session and batch state live in **device-sync-service** (Cassandra + service TTL). Gateway handlers call `DeviceSyncClient` only; Redis bootstrap session/batch keys are not written here.

| Event | Input | Output |
|---|---|---|
| `sync:device:request_bootstrap` | — | `sync:device:bootstrap:started`; `sync:device:bootstrap:requested` to the primary device. Mobile role → `sync:error{ADMIN_NOT_ALLOWED}` |
| `sync:device:bootstrap:accepted` | `{ sessionId, targetDeviceId, chatsCount }` | `sync:device:bootstrap:start_transfer` to the primary; `sync:device:bootstrap:accepted` to the web device |
| `sync:device:bootstrap:batch` | `{ sessionId, targetDeviceId, batchIndex, conversations[] }` | `sync:device:bootstrap:batch:ack` to both sides; failures → `sync:device:bootstrap:cancelled` |
| `sync:device:bootstrap:session:info` | `{ deviceId }` | same event with session state |
| `sync:device:bootstrap:get:conversions` | `{ sessionId, batchIndex }` | `sync:device:bootstrap:get:conversions:ack` `{sessionId, batchIndex, conversations}` |
| `sync:device:bootstrap:completed` | `{ sessionId }` | — |

#### WebRTC call signaling (`callRoomId` is UUIDv7; missing room / failed gate → `call:notfound`)
| Event | Input | Output |
|---|---|---|
| `call:start` | `{ calleeId, callType: VOICE\|VIDEO, chatType: DIRECT\|GROUP, envelopes[1..3]{receiverDeviceID, ciphertext} }` | `call:ringing` to caller; `call:incoming` to callee devices; `call:busy` (blocked) / `call:not:allowed` (privacy) |
| `call:rejected` | `{ callRoomId }` | `call:rejected` to the other party's devices |
| `call:ringing:accepted` | `{ callRoomId }` | `call:ringing:accepted` to caller device |
| `call:accept` | `{ callRoomId }` | `call:accepted` `{callRoomId, config{urls, credential}, …}`; DIRECT: `call:accepted:by:another:device`, `call:already:accepted`, `call:already:accepted:by:this:device` |
| `call:join:with-webrtc` | `{ callRoomId }` | `call:join:with-webrtc:ack` `{callRoomId, routerRtpCapabilities, sendTransport, recvTransport, existingProducers}` |
| `call:connect:webrtc` | `{ callRoomId, transports[2]{transportId, dtlsParameters} }` | `call:connect:webrtc:ack` |
| `call:restart:ice` | `{ callRoomId, transportId }` | `call:restart:ice:ack` |
| `call:produce` | `{ callRoomId, transportId, kind, rtpParameters }` | `call:produce:ack` `{producerId}`; `call:new:producer` to other members |
| `call:consume` | `{ callRoomId, producerId, rtpCapabilities }` | `call:consume:ack` |
| `call:set:preferred:layers` | `{ callRoomId, consumerId, spatialLayer, temporalLayer? }` | `call:set:preferred:layers:ack` |
| `call:get:producers` | `{ callRoomId }` | `call:get:producers:ack` `{producers[]}` |
| `call:mute:toggle` | `{ callRoomId, producerId, muted, kind? }` | `call:mute:toggle:ack`; `call:muted` / `call:unmuted` to other members |
| `call:status` | `{ callRoomId }` | `call:status:ack` `{callType, chatType, status, callerId, calleeId}` |
| `call:reconnected` | `{ callRoomId }` | `call:reconnected` to other members |
| `call:leaved` | `{ callRoomId }` | `call:ended` `{callRoomId, userId}` |

> Frontend-oriented details for several flows are in `docs/frontend-*.md` and `docs/call-events.md`.

### 4.4 Inbound Kafka consumers

`ConsumerRunner` (`infrastructure/messaging/kafka/runner.go`) runs **one** Sarama consumer group (`kafka.consumer_group`) over the union of registered handler topics (`cmd/gateway/providers.go`). Messages are processed synchronously per partition. The offset is **marked after every message, including handler errors and panics** (no retry, no DLQ). Initial offset is `OffsetOldest`.

| Topic | Handling | Resulting client event(s) |
|---|---|---|
| `user-contacts-updated` | Persist via `AppendBatch`, then emit to the user's other devices | `user:sync:contacts` |
| `user-blocking-events` | `UserBlocked` / `UserUnblocked` (`user-blocked-populate` ignored) | `USER_BLOCKED` / `USER_UNBLOCKED` to the blocker; offline `user:presence:update` to the blocked user |
| `user-account.events` | `user.display_name.updated` / `user.bio.updated` `{userId, deviceId}` (unknown actions skipped) | `user:update:profile` `{userId, deviceId}` to owner's other devices |
| `signal-keys.events` | Actions: `user.device.added` / `user.device.removed` / `user.deleted` / `key_bundle.opk.low` (unknown actions skipped) | `user:update:devices`; `SESSION_LOGOUT` + `user:update:devices`; `DEVICE_OPK_LOW` to the device |
| `send-notification` | Validate → dispatcher → push provider (placeholder) | — |
| `user.profile-picture.events` | `uploaded` / `deleted`, contacts gated by profile-photo visibility | `user:update:profile:picture` |
| `group.events` | created / deleted / member_* / member_left; also `group.message.receipt_status` (slim) | `group:state:changed` …; receipt → live `group:message:delivered:sync` / `group:message:read:sync` via `RouteToUser` (no DES). Offline: `group:receipts:sync` → GMS `SyncSenderReceiptStatuses` |

Topic constants: `internal/domain/messaging/topics.go`; handlers: `internal/application/messaging/<topic>/`.

### 4.5 Inbound NATS subscriptions

`QueueSubscribe` with queue group `nats.consumer_queue_group` (`socket-gateway`); errors and panics are logged and dropped.

| Subject (YAML) | Handling |
|---|---|
| `presence.user` | Reads `presence:subs:{userId}` and sends `PRESENCE_UPDATE` `{userId, status, lastSeenAt}` to each subscriber device |
| `media.events.>` | `producer.quality.degraded` / `recovered` → `call:peer:connection:quality` to other call members; other types are logged |

### 4.6 Rate limiting & ordering (cross-cutting middleware)

- **Rate limiting** (`ratelimit.enabled`): every registered event maps to a category rule (send, mutate, signal, read, room, auth, bootstrap, bootstrap_transfer, call_init, call_signal). Startup fails if a registered event has no rule. Two tiers: per-user `rl:{event}:u:{userId}`, then per-IP `rl:{event}:ip:{ip}` (capacity × `ip_multiplier`). L2 is a Redis Lua token bucket (dedicated go-redis client) that leases token batches into an in-memory L1 lease cache. On Redis error the limiter **fails open**. A rejected event is dropped (no disconnect), as described in §4.1.
- **Ordered lanes** (`socketio.lanes.*`): upstream Socket.IO dispatches each packet on its own goroutine, so the patched library routes each inbound event into one of five per-socket FIFO lanes (presence, chat, receipt, call, default). Middlewares and the listener run inside the lane worker. Startup fails if a registered event has no lane. On overflow the ack is answered with `overloaded`. Repeated overflow (`overflow_disconnect_after`) or the abandon limit (`on_abandon_limit`) disconnects the socket. See `docs/socket-ordering.md`.

### 4.7 gRPC / GraphQL

This service exposes **no** inbound gRPC or GraphQL server. It is a gRPC **client** only (see §5.1).

---

## 5. Outbound Communication

### 5.1 Synchronous — gRPC clients

Connection management: `internal/infrastructure/grpc/manager/`. Nine peers are configured under `grpc.<peer>` (host, port, timeout, keepalive, `insecure`); the API key comes from Vault (`self/grpc`). Details:
- **Interceptor chain:** unary chain is circuit breaker (outermost, one per peer) → retry → `x-api-key` metadata (omitted when the key is empty), plus OTel instrumentation; server-streaming RPCs (`SyncGroups`) attach `x-api-key` via `grpc.WithChainStreamInterceptor(interceptor.StreamAPIKey(...))`.
- **Retry:** idempotent methods are retried on any configured retryable code; non-idempotent methods (`grpc/method/idempotency.go`) are retried only on `UNAVAILABLE`.
- **Policy:** one global retry and breaker policy (`grpc.resilience`) applies to all peers.
- **Transport:** only plaintext works; `insecure: false` fails dialing ("TLS dialing not implemented").
- **Health:** no startup health check for gRPC. Client constructors obtain their `ClientConn` at DI time; `grpc.NewClient` connects on first RPC.

| Peer (`grpc.<peer>`) | RPCs called by this gateway |
|---|---|
| `user_presence` | `IsUserOnline`, `AreUsersOnline` |
| `user_account` (`UserAccountInternalService`) | `GetUserPrivacySettings`, `GetUsersPrivacySettings`, `GetUserNotificationSettings` |
| `media` (SFU) | `CreateRoom`, `CreateWebRtcTransport`, `ConnectWebRtcTransport`, `RestartIce`, `Produce`, `Consume`, `SetConsumerPreferredLayers`, `GetProducers`, `MuteProducer`, `UnmuteProducer`, `CoturnConfig`, `LeaveRoom` |
| `user_device_cache` (peer → signal-keys `UserDeviceService`) | `CacheUserDevices` |
| `device_event_store` | `AppendBatch`, `LoadBatch` |
| `message_state` | `GetChatStates` (IDENTIFY), `GetChatState` (receipt acks) |
| `group_messaging` | `GetGroupMembers`, `ListUserGroups` (`GroupInternalService`); `GetGroupFence` via `group:fence`; `SendGroupMessage` via `group:send:message`; `GetSenderKeys` via `group:keys:get`; `GetGroupDevices` via `group:devices:get`; `PutSenderKeys` via `group:keys:put`; `DeleteGroupMessage` via `group:delete:message`; `HideGroupMessages` via `group:delete:message:me`; `EditGroupMessage` via `group:edit:message`; `ClearGroupMessages` via `group:clear:chat`; `AckGroupMessageDelivered` via `group:message:delivered`; `AckGroupMessageRead` via `group:message:read`; `GetGroupMessageReceipts` via `group:message:info`; `SyncSenderReceiptStatuses` via `group:receipts:sync`; `SyncGroups` (server-streaming) via `group:sync` |
| `device_sync` | `DeviceSyncService`: `RequestBootstrap` (`sync:device:request_bootstrap`), `AcceptBootstrap` (`sync:device:bootstrap:accepted`), `AppendBatch` (`sync:device:bootstrap:batch`), `GetConversations` (`sync:device:bootstrap:get:conversions`), `CompleteBootstrap` (`sync:device:bootstrap:completed`) and `GetSessionInfo` (`sync:device:bootstrap:session:info`) are consumed |

### 5.2 Asynchronous — Kafka producers

All application publishing goes through the **sync producer** (idempotent, `WaitForAll`, `MaxOpenRequests=1`, `Retry.Max=5`, Snappy; message key = aggregate id). The async producer is constructed, health-checked and closed, but no application code publishes through it.

| Topic | Producer | Payload / trigger |
|---|---|---|
| `send-notification` | `notificationpublisher` → `NotificationBuffer` (batched `PublishBatch`, flush by size/interval; full buffer rejects, failed flush is logged and dropped) | `{userIds[], notificationType, payload}` from direct-message, call-incoming and call-ended notification processors |
| `message-state` | `chatstatepublisher` | Chat-state envelopes on delivered/seen acks and on new direct messages |
| `message.delivery.miss` | routing `missreporter` (detached goroutine, 5s timeout; falls back to logging) | `{messageId, userId, deviceId, reason, observedAt, traceId}` |
| `user-blocking-events` (`user-blocked-populate`), `user-contacts-populate`, `user-account-populate` | `usercachebootstrap` (after IDENTIFY, on cache-key miss) | `{id, action, data{userId}}` cache-warm requests |

### 5.3 Asynchronous — NATS publishers

Core NATS, fire-and-forget:

| Subject (YAML) | Payload | Trigger |
|---|---|---|
| `presence.device.online` | `{userId, deviceId, platform}` | IDENTIFY when active; `app:state` → foreground |
| `presence.device.offline` | `{userId, deviceId, platform}` | Disconnect when active; `app:state` → background |
| `presence.device.heartbeat` | `{userId, deviceId, platform}` | `HEARTBEAT` when active |

### 5.4 Data stores & infrastructure (resources)

| Resource | Usage |
|---|---|
| **Redis-protocol store** (code comments call it Dragonfly; addressed via `REDIS_*` secrets) | Three separate go-redis clients to the same address/DB: (1) the application cache, which also backs the routing registry and node leases; (2) a dedicated routing pub/sub transport client; (3) a dedicated rate-limit client. |
| **Kafka** | Inbound platform events (§4.4) and outbound topics (§5.2). |
| **NATS** | Presence publishing and presence / media-event subscriptions. |
| **DeviceEventStore** (external, gRPC) | Durable per-device event stream (`AppendBatch` / `LoadBatch`). |
| **Vault** | Secrets at boot via confkit (§8). |
| **OTLP collector** | Traces, metrics, logs (`otel.*`, endpoint from Vault). |
| **Push provider (FCM/APNS)** | Placeholder only: `infrastructure/notification/push` logs "would deliver" and returns nil. |

---

## 6. Directed Routing (cross-node delivery)

The Socket.IO server runs with the **in-memory default adapter** (`NewServer(..., nil)`; no Socket.IO Redis adapter, no rooms). All server→client delivery goes through `application/routing/dispatcher.Dispatcher`:

- `EmitLocal(socketID, …)` — emit to a socket on this node (acks, request/response replies).
- `RouteToUser` / `RouteToUsers` / `RouteToDevice` — cross-node delivery.

### 6.1 Delivery flow

```
Dispatcher.RouteTo* → DeliverMessage use case
  → resolver (local TTL cache; cold users fetched in one batch from the registry: reg:user:* → reg:sess:*)
  → routing table grouped by node and shard (FNV-32a(socketId) mod inbox_shards)
  → publish envelope to Redis pub/sub channel inbox:{nodeId}:{shard}
destination node: NodeDispatcher (one bounded queue + worker per shard)
  → DispatchInbound use case (dedup on messageId|socketId)
  → LocalDispatcher.EmitLocal → socket.Emit("message", payload)
```

Envelope JSON: `{"m": messageId, "t": traceId, "e": event, "g": [{"s": socketId, "u": userId, "d": deviceId}], "p": <raw JSON payload>}`.

### 6.2 Registration & liveness

- **Register on connect** (`hello.OnConnect` → `RegisterConnection`). It allocates a per-socket epoch, writes the local session table, then runs `register.lua` (newest epoch wins). A stale registration disconnects the socket. A transient failure retries in the background (100ms→5s backoff, budget `routing.conn_ttl`).
- **Deregister on disconnect.** It runs `deregister.lua`, which deletes only on an exact epoch match.
- **Heartbeat manager:**
  - Renews the node lease (`node:lease:{nodeId}`, incarnation token) every `lease_renew`.
  - Re-asserts all local sessions when the lease was not continuous.
  - Refreshes `reg:sess:*` TTLs in batches for sockets that sent `HEARTBEAT`.
- **Reaper.** Nodes whose lease has been absent longer than `reap_grace` are reaped under a `reap:lock:{nodeId}`, with epoch-fenced Lua scripts. The node is removed from `node:registry` only when its session hash is empty.
- **Graceful shutdown.** The routing module cleanup closes the transport and registry pruner, then calls `deregister_node.lua` (best effort; see §16).

### 6.3 Misses & backpressure

Miss reasons are `no_connection`, `socket_gone`, `inbox_overflow`, `publish_failed` and `registry_unavailable`. They are reported to Kafka `message.delivery.miss`. A full shard queue drops the envelope (`inbox_overflow`). Device events that were already persisted are recoverable through replay (§7.1).

### 6.4 Redis keys (routing)

| Key | Type | Content |
|---|---|---|
| `reg:sess:{socketId}` | STRING, TTL `conn_ttl` | JSON session record (userId, deviceId, socketId, nodeId, epoch, …) |
| `reg:user:{userId}` | SET | socket ids |
| `reg:node:{nodeId}` | HASH | socketId → `userId\|deviceId\|epoch` |
| `node:lease:{nodeId}` | STRING, TTL `lease_ttl` | incarnation token |
| `node:registry` | SET | node ids |
| `reap:candidate:{nodeId}` / `reap:lock:{nodeId}` | STRING | reaper bookkeeping |
| channel `inbox:{nodeId}:{shard}` | pub/sub | routed envelopes |

Design notes: `docs/directed-routing-design.md`, `docs/routing-README.md`, `docs/routing-lease-reap-correctness.md`.

---

## 7. Data Model

### 7.1 Durable device events — external DeviceEventStore

The gateway does **not** own a durable store:
- **Persist:** fan-out flows build entries `{deviceId, userId, eventType, payload, idempotencyKey?}` and call gRPC `AppendBatch` once per logical event. The response must correlate 1:1 with the request.
- **Emit:** `eventdispatcher.EmitAssigned` sends each event via `RouteToDevice` with the store-assigned `device_seq`. Emit failures are logged; replay recovers them.
- **Replay:** `IDENTIFY` (`lastDeviceEventSeq`) and `DEVICE_SYNC_NEXT` call `LoadBatch(deviceId, afterSeq)`. The page size and `hasMore` are owned by the store. The gateway replies `DEVICE_EVENT_BATCH {events, nextSeq, hasMore}`; undecodable rows are skipped and the cursor advances past them.

### 7.2 Ephemeral store — Redis key schemas (application)

From `internal/application/cache/keys/` (TTL values from `redis.ttl.*` in YAML):

| Key pattern | Structure | Owner / use |
|---|---|---|
| `presence:{userId}`, `presence:last_seen:{userId}`, `presence:last_activity:{deviceId}` | SET / STRING / STRING | Written by the presence service; read here |
| `presence:subs:{watchedUserId}` | HASH subscriberDeviceId → subscriberUserId (TTL) | Written by `CHAT_JOIN`, removed by `CHAT_LEAVE` |
| `contacts:{userId}:outgoing` / `:incoming` | SET | Cross-service, read-only |
| `account:privacy:{userId}`, `account:notification:{userId}` | JSON | Read with gRPC fallback |
| `block:user:{userId}` | SET | Read |
| `group:info:{groupId}`, `group:members:{groupId}` | JSON / HASH | Read with gRPC fallback |
| `user:{userId}:devices` | HASH deviceId → JSON | Cross-service, read |
| `admin:online-device:{userId}` | STRING (TTL) | Gateway-owned (mobile device online tracking) |
| `call:room:{callRoomId}`, `call:members:{callRoomId}` | STRING / HASH deviceId → userId | Gateway-owned call state |
| `dm:msgid:{senderId}:{clientMessageId}` | STRING (SETNX, TTL) | Direct-message id dedup |
| `sync:device:bootstrap:allow:{deviceId}` | STRING | Written by pairing; read by device-sync-service (gateway no longer owns session/batch keys) |
| `rl:{event}:u:{userId}`, `rl:{event}:ip:{ip}` | Token bucket (Lua) | Rate limiting |

Routing keys are listed in §6.4.

---

## 8. Configuration

Configuration is **not** read from individual environment variables. At boot (`cmd/gateway/boot.go`, `internal/config`):
1. confkit options are read from the process environment.
2. `config/config.{APP_ENV}.yaml` (relative to the working directory) is parsed.
3. Secrets are loaded from **Vault**. With `APP_ENV=local`, confkit reads each secret from a process env var of the same name instead.
4. Everything is validated; any problem → stderr + exit code `1`.
5. The confkit Vault token is revoked and the YAML/secrets are mapped to `internal/infrastructure/config.Config`.

There are no defaults in code for YAML keys (a missing key is the zero value and usually fails validation). The exceptions are a few fields normalised in providers (e.g. lanes `enabled` defaults to true when omitted).

**Process environment (confkit):**

| Variable | Required | Default |
|---|---|---|
| `APP_ENV` | yes — selects the YAML file; must equal `identity.environment` and `otel.deployment_environment` | — |
| `CONFKIT_SERVICE` | yes — must equal `identity.service_name` | — |
| `VAULT_ADDR`, `VAULT_ROLE_ID` | yes, unless `APP_ENV=local` | — |
| `VAULT_SECRET_ID_FILE` | no | `/run/secrets/vault_secret_id` |
| `CONFKIT_KV_MOUNT` / `CONFKIT_PREFIX` / `CONFKIT_TIMEOUT` | no | `kv` / empty / `60s` |

**Secrets (Vault path → keys; secret values not shown):**

| Path | Keys |
|---|---|
| `shared/redis` | `REDIS_HOST`, `REDIS_PORT`, `REDIS_PASSWORD`, `REDIS_DB` |
| `shared/kafka` | `KAFKA_BROKERS`, `KAFKA_USERNAME`, `KAFKA_PASSWORD` (required non-empty only when `kafka.sasl_enabled`) |
| `shared/otel` | `OTEL_EXPORTER_OTLP_ENDPOINT`, `OTEL_SERVICE_VERSION` |
| `shared/nats` | `NATS_URL`, `NATS_USER`, `NATS_PASSWORD` |
| `self/jwt` | `JWT_MOBILE_ACCESS_SECRET` (required) |
| `self/grpc` | `<PEER>_GRPC_API_KEY` for `USER_PRESENCE`, `USER_ACCOUNT`, `MEDIA`, `USER_DEVICE_CACHE`, `DEVICE_EVENT_STORE`, `MESSAGE_STATE`, `GROUP`, `DEVICE_SYNC` |

**YAML sections:** `server` (`internal_port`, `run_mode`), `identity`, `otel`, `redis` (pool, timeouts, `ttl.*`), `kafka` (client id, consumer group, SASL/TLS), `nats` (subjects, queue group, timeouts), `socketio` (path, ping, buffer size, `websocket_only`, CORS, `adapter_channel_prefix`, `lanes.*`), `grpc.<peer>` + `grpc.resilience.{retry,breaker}`, `async_runner`, `notification_buffer`, `device_replay`, `bootstrap`, `identify`, `auth`, `ratelimit`, `routing`.

Values for the shipped environments live in `config/config.{local,develop,qa}.yaml` (e.g. `server.internal_port` is `8080` locally and `80` in develop/qa). `cmd/configcheck` prints the effective configuration with secrets masked.

---

## 9. Authentication & Security

- **Connection authentication:** delegated to the upstream API gateway. The service trusts the `X-User-*`, `X-Device-Id`, `X-Platform-Id`, `X-Real-Ip` and `X-Token-Expire-Time` handshake headers. It validates their format (UUIDv7 user id, role `user.mobile` or `user.web`, platform `Android` or `Web`, future expiry) but does not verify a token at connect time. Missing or invalid headers cause a silent disconnect.
- **Per-event re-validation:** in-memory only (no Redis, no JWT), including token-expiry enforcement with a grace period (§4.2).
- **Token refresh for mobile:** `auth:access-token:resume` verifies an HS256 JWT signed with `JWT_MOBILE_ACCESS_SECRET` and extends the session expiry.
- **Roles:** the only roles are `user.mobile` and `user.web`. Gates labelled "admin" in the code are `role == user.mobile`. Examples: `GET_MY_FULL_DEVICES` (mobile only), `sync:device:request_bootstrap` (web only), and admin-device tracking.
- **Transport:**
  - CORS is configurable: `socketio.cors_allowed_origins` (shipped YAML: `*`) with `cors_allow_credentials`.
  - gRPC uses a per-peer `x-api-key` over plaintext (TLS not implemented).
  - Kafka supports SASL (PLAIN / SCRAM-SHA-256/512) and TLS.
- **Abuse controls:** per-event rate limiting (user + IP tiers, fail-open), per-socket lane capacity / timeouts, and `max_http_buffer_size`.
- **Content confidentiality:** message payloads are end-to-end encrypted per device (`envelopes[]` of `{deviceId, ciphertext}`). The gateway routes and persists ciphertext only.
- **Privacy gating:** `CHAT_JOIN` (`canViewLastSeen`) and presence queries use privacy settings and block status. Call start checks block status and privacy (fail-closed).

---

## 10. Internal Service Architecture Diagram

```mermaid
flowchart TD
    subgraph Clients
        DEV[Web / Mobile devices]
    end
    APISIX[Upstream API gateway<br/>injects X-User-* headers] --> HTTP
    DEV <-->|Socket.IO over WebSocket| APISIX

    subgraph Node[Gateway node]
        HTTP[HTTP server<br/>/health + Socket.IO path] --> SIO[Socket.IO server<br/>in-memory adapter]
        SIO --> MW[Lanes → connect auth → auth guard → rate limiter]
        MW --> HANDLERS[Event handlers<br/>interfaces/socketio]
        HANDLERS --> UC[Use cases & services<br/>application]
        CONS[Kafka / NATS consumers<br/>application/messaging] --> UC
        UC --> DISP[Routing Dispatcher]
        DISP -->|EmitLocal| SIO
        DISP --> ROUTER[DeliverMessage + resolver]
        NDISP[NodeDispatcher<br/>inbox shards] --> LOCAL[LocalDispatcher] --> SIO
        HB[Heartbeat / lease / reaper]
    end

    ROUTER -->|registry lookup| REDIS[(Redis / Dragonfly)]
    ROUTER -->|PUBLISH inbox:node:shard| REDIS
    REDIS -->|SUBSCRIBE own inbox| NDISP
    HB --> REDIS
    UC -->|cache, call state, presence subs| REDIS
    UC -->|rate-limit buckets| REDIS

    UC --> GRPC[gRPC clients<br/>breaker → retry → x-api-key]
    GRPC --> PEERS[(user_presence, user_account, media,<br/>user_device_cache, device_event_store,<br/>message_state, group, group_messaging,<br/>device_sync)]

    KAFKA[(Kafka)] --> CONS
    UC -->|send-notification, message-state,<br/>cache populate| KAFKA
    ROUTER -->|message.delivery.miss| KAFKA
    NATS[(NATS)] --> CONS
    UC -->|presence.device.*| NATS
```

---

## 11. Build, Deployment & Operations

**Local build / run (`Makefile`):**
- `make build` → `go build -o bin/gateway ./cmd/gateway`
- `make run` → `go run ./cmd/gateway`
- `make wire`, `make proto` / `make proto-tools`, `make tidy`, `make clean`
- `run.local.sh` sources `.env` and exports `APP_ENV=local`, `CONFKIT_SERVICE=socket-gateway-service`.
- There is no test or lint target.

**Process lifecycle (`cmd/gateway/main.go`, `app.go`):**
1. Load config, then set up otelkit, then build the Wire graph. Any failure → exit `1`. Some constructors also fail fast here: they ping Redis (cache, rate-limit and routing transport clients) and connect to NATS.
2. Run startup health checks serially: `redis`, `kafka-producer`, `kafka-consumer`, `kafka-sync-producer`, `nats`. Any failure → exit `2`.
3. Install the Socket.IO handlers.
4. Run the components in one errgroup: the HTTP/Socket.IO server, the Kafka consumer runner, the NATS consumer runner and the routing module (inbox dispatcher + heartbeat/reaper loops). A component error → exit `3`.
5. On SIGINT/SIGTERM, shutdown runs with a 30s bound. The order is Socket.IO server (closes sockets, then HTTP shutdown bounded by `ping_timeout`), async runner, notification buffer, gRPC manager, Kafka consumer, Kafka producer, Kafka sync producer, NATS, Redis cache, and finally the OTel provider flush. The deferred Wire cleanup then runs the remaining closers: rate-limit lease cache and Redis client, routing module.
6. Exit `0` after shutdown, even if shutdown errored or timed out (errors are logged).

The only HTTP endpoints are `GET /health` (static `200 ok`, no dependency checks) and the Socket.IO path; see [`REST_API.md`](REST_API.md). There is no metrics, pprof or other listener. Telemetry is pushed via OTLP.

**Container (`devops/dockerfiles/Dockerfile`):**
- Multi-stage build: a `golang:1.25.0` builder produces `socket-gateway-service` and `configcheck` (`CGO_ENABLED=0`, linux/amd64). The runtime image is `alpine:3.20-tools`.
- It copies `config/` and removes `config.local.yaml`.
- `EXPOSE 80`; `CMD ["./socket-gateway-service"]`.

**Deployment (`devops/docker-compose.yml`, `devops/docker-compose-qa.yml`):**
- A single service on the external network `shared_network`, with `restart: always` and an `extra_hosts` entry for `media-service`.
- confkit env vars are passed in; the Vault secret id is mounted at `/run/secrets/vault_secret_id`.
- No published ports and no compose healthcheck.

**CI/CD (GitLab, `devops/.gitlab-ci.yml` + `devops/pipes-develop/`, `devops/pipes-qa/`):**
- Stages: `startup-develop-pipeline`, `deploy-develop-pipeline`, `startup-qa-pipeline`, `deploy-qa-pipeline`, triggered on the `develop` and `qa` branches.
- Startup decodes and validates CI variables. Deploy builds and pushes the image, copies the compose file over SSH and runs `docker compose up -d`.
- CI does not run tests.

**Tests:** about 205 `*_test.go` files outside `third_party/` (unit tests with testify; Redis behaviour via miniredis), plus benchmarks under `bench/`. They are run manually (`go test ./...`), not in CI.

---

## 12. Key End-to-End Flows

These diagrams show the order of operations as implemented. They abbreviate the participants: GW is this gateway node, DES the DeviceEventStore, and MS the message-state service.

### 12.1 Connect + IDENTIFY

```mermaid
sequenceDiagram
    autonumber
    participant C as Client
    participant UP as Upstream gateway (APISIX)
    participant GW as Gateway node
    participant R as Redis
    participant MS as message_state (gRPC)
    participant N as NATS
    participant DES as DeviceEventStore (gRPC)

    C->>UP: WebSocket upgrade + access token
    UP->>GW: Socket.IO handshake + X-User-* headers
    GW->>GW: attach lanes (gated), BuildSessionFromHeaders
    alt invalid / missing header or expired token
        GW-->>C: disconnect (silent)
    end
    GW->>R: register.lua (reg:sess, reg:user, reg:node; epoch-fenced)
    GW->>GW: install auth guard, rate limiter, handlers; open lanes
    C->>GW: IDENTIFY {lastDeviceEventSeq, appState, chatStatesUpdatedAfterMs}
    par
        GW->>R: user's other devices
    and
        GW->>MS: GetChatStates (3s budget, degrades to [])
    end
    GW-->>C: IDENTIFY_ACK {profile, config, devices, chatStates, ...}
    opt appState active
        GW->>N: presence.device.online
    end
    GW->>GW: user-cache bootstrap (Kafka populate request on cache miss)
    GW->>DES: LoadBatch(deviceId, lastDeviceEventSeq)
    opt rows exist
        GW-->>C: DEVICE_EVENT_BATCH {events, nextSeq, hasMore}
    end
```

### 12.2 Direct message send (durable-before-ack)

```mermaid
sequenceDiagram
    autonumber
    participant A as Sender device
    participant GW as Gateway node
    participant R as Redis
    participant DES as DeviceEventStore
    participant RT as Directed routing
    participant B as Receiver devices
    participant A2 as Sender's other devices
    participant K as Kafka

    A->>GW: DIRECT_MESSAGE_SEND {messageId, envelopes[1..5], ...}
    GW->>GW: decode + validate (BAD_REQUEST on failure)
    GW->>R: server messageId/timestamp fixed per (sender, clientMessageId)
    GW->>GW: block check (fail-open)
    GW->>DES: ONE AppendBatch (receiver DELIVERED rows + companion SYNC rows, idempotency keys)
    alt persist fails
        GW-->>A: INTERNAL_SERVER_ERROR (no ack; resend is idempotent)
    end
    GW-->>A: DIRECT_MESSAGE_SEND_RESPONSE {chatId, messageId, clientMessageId, canSeen}
    par emit with store-assigned deviceEventSeq
        GW->>RT: RouteToDevice → B: DIRECT_MESSAGE_DELIVERED
    and
        GW->>RT: RouteToDevice → A2: DIRECT_MESSAGE_SYNC
    end
    opt receiver has not blocked sender
        GW->>K: message-state (chat-message-new, raises unread count)
        GW->>K: send-notification (async; only if receiver's primary device is offline and push enabled)
    end
```

If the sender is blocked, the ack still succeeds with `canSeen=false` and nothing is persisted or emitted to the receiver, so a block cannot be detected from the sender's side.

### 12.3 Cross-node delivery

```mermaid
sequenceDiagram
    autonumber
    participant UC as Use case (node A)
    participant D as Dispatcher + resolver (node A)
    participant R as Redis registry
    participant PS as Redis pub/sub
    participant ND as NodeDispatcher (node B, shard k)
    participant S as Socket on node B

    UC->>D: RouteToUser / RouteToDevice(event, payload)
    D->>D: resolver cache hit?
    alt miss
        D->>R: pipelined SMEMBERS reg:user:* then MGET reg:sess:*
    end
    D->>D: group targets by node and shard
    D->>PS: PUBLISH inbox:B:k {m, t, e, g[], p}
    alt 0 subscribers / publish error
        D->>D: report miss → Kafka message.delivery.miss
    end
    PS->>ND: envelope (bounded per-shard queue; overflow → miss)
    ND->>ND: dedup (messageId|socketId)
    ND->>S: emit "message" {event, status, data}
```

### 12.4 Call setup (DIRECT)

```mermaid
sequenceDiagram
    autonumber
    participant A as Caller
    participant GW as Gateway
    participant R as Redis
    participant DES as DeviceEventStore
    participant B as Callee devices
    participant M as media (SFU, gRPC)

    A->>GW: call:start {calleeId, callType, chatType, envelopes}
    GW->>GW: self-call guard; CanCall (block + calls-visibility)
    alt blocked / not allowed
        GW-->>A: call:busy / call:not:allowed
    end
    GW->>R: call:room + caller member (concurrently, with TTL)
    GW->>DES: AppendBatch call:incoming rows (one per callee device)
    GW-->>A: call:ringing {callRoomId}
    GW->>B: call:incoming (per-device ciphertext + deviceEventSeq)
    GW->>GW: push notification (async, if callee primary device offline)
    B->>GW: call:accept
    GW->>R: atomic first-device claim (Lua on call:members)
    par
        GW->>M: CoturnConfig (TURN credentials)
    and
        GW->>R: status → inprogress
    end
    GW-->>B: call:accepted {config{urls, credential}, ...}
    GW->>A: call:accepted
    GW->>B: call:accepted:by:another:device (other callee devices)
    A->>GW: call:join:with-webrtc / connect / produce / consume
    GW->>M: CreateRoom, CreateWebRtcTransport, ConnectWebRtcTransport, Produce, Consume
```

### 12.5 Delivered / seen receipts

On `DIRECT_MESSAGE_DELIVERED_ACK` / `DIRECT_MESSAGE_SEEN_ACK`:
1. The gateway checks the current chat state with message_state `GetChatState` (250ms budget), so acks the user's own devices already made are suppressed.
2. It publishes a two-record batch (self + peer) to Kafka `message-state`.
3. Only if the cursor advanced does it notify the sender (`DIRECT_MESSAGE_DELIVERED_CONFIRM` / `DIRECT_MESSAGE_SEEN`) and, for seen, sync the user's own sessions (`DIRECT_MESSAGE_SEEN_SYNC`).

---

## 13. Reliability & Failure Handling

| Failure | Behaviour |
|---|---|
| DeviceEventStore `AppendBatch` fails on send / edit / sync | No success ack and no emit; the client gets `INTERNAL_SERVER_ERROR` and resends. Idempotency keys (`{clientMessageId}:{deviceId}:{eventType}`) prevent duplicate rows. |
| Realtime emit of a persisted event fails, or the device is offline | Logged only; the device recovers it through `LoadBatch` replay (IDENTIFY / `DEVICE_SYNC_NEXT`). |
| Target has no live socket, inbox overflow, publish to zero subscribers, registry unavailable | Reported as a typed miss to Kafka `message.delivery.miss`, falling back to a log. |
| Node crash | Its lease expires. Other nodes' reapers detect it after `reap_grace`, take `reap:lock`, and remove its sessions in epoch-fenced batches. |
| Lease gap on a live node (e.g. a Redis hiccup) | The next renewal detects the gap and re-asserts every local session with a fresh epoch. |
| Reconnect race (old and new registration for the same socket) | Epoch fencing in `register.lua` / `deregister.lua`: the newest epoch wins, and a stale register disconnects. |
| Duplicate envelope delivery | Per-node dedup on `messageId|socketId` (TTL set). |
| Routing registration fails at connect | The socket is kept; registration retries in the background with exponential backoff, bounded by `conn_ttl`. |
| gRPC peer unhealthy | The per-peer circuit breaker opens and fails fast with `UNAVAILABLE`. Retries use backoff with jitter, and non-idempotent RPCs are retried only on `UNAVAILABLE`. |
| Degradable lookups fail | `IDENTIFY` devices / chat states → `[]`; `CHAT_JOIN` devices → `[]`, `canViewLastSeen` → false; presence resolver → hidden; block check on send → fail-open; push presence gate → treat as online (no push); call permission → fail-closed. |
| Rate-limit store (Redis) error | Fail-open (event allowed); counted and logged with sampling. |
| Lane full / event stuck | The ack is answered `overloaded`; an abandoned event is timed out. Optional disconnect after N overflows or on the abandon limit. |
| Panic in a middleware, listener, lane worker, connection setup or disconnect hook | Recovered, logged, and (where a client is waiting) answered with `INTERNAL_SERVER_ERROR`; a panic during connection setup drops the socket. |
| Async background task | Bounded worker pool, with a timeout and panic safety per task; the task is dropped when the queue is full. |
| Kafka handler error | Logged; the offset is still committed (at-most-once, see §16). |

---

## 14. Scalability & Performance Design

- **Stateless nodes, shared registry.** Session ownership lives in Redis (`reg:*`), so nodes can be added or removed. Each node subscribes only to its own `inbox:{nodeId}:{shard}` channels, so cross-node traffic grows with the targeted sockets, not with the cluster size.
- **Sharded inbox.** `routing.inbox_shards` channels per node, each with its own bounded queue and worker. Sockets map to shards by FNV-32a hash, which keeps per-socket order while processing in parallel.
- **Batched registry I/O.**
  - Lookups take two round trips for any number of users: a pipelined `SMEMBERS`, then one `MGET`.
  - Re-assert, reap and TTL refresh run as pipelined Lua or `EXPIRE` in chunks of 500.
  - Heartbeat TTL touches are coalesced in an 8192-slot buffer and flushed every `conn_refresh_window`.
- **Resolver cache.** Per-user socket lists are cached locally (`resolve_cache_ttl`, `resolve_cache_max`), with a single targeted refetch when a requested device is missing.
- **Lean envelope.** The payload is spliced into the routing envelope as raw JSON (`"p"`, no base64), so it is not re-encoded or inflated in transit.
- **Lock-light state.** The session table, epoch allocator, dedup set and rate-limit L1 cache are sharded maps.
- **Rate limiting off the hot path.** Most checks are served from leased tokens in memory (`lease_batch`, `lease_ttl`). Redis Lua (`EVALSHA`, bounded by `l2_timeout`) is hit only to refill a lease.
- **Concurrency where it is safe.** IDENTIFY fetches devices and chat states in parallel. Device-event emits run per device in parallel. Call accept runs the TURN fetch and the state transition concurrently. Notifications are batched (`notification_buffer`) into `PublishBatch`.
- **Isolation by lane.** Lanes have separate capacities (`queue_capacity_overrides`), so heavy call signaling or bootstrap traffic cannot delay chat messages or receipts on the same socket.
- **Connection pools.** Separate Redis clients for the cache, routing pub/sub and rate limiting prevent a pub/sub or rate-limit burst from starving cache calls.
- **Benchmarks.** `bench/` and `docs/routing-*-bench-*.txt` record before/after measurements of the routing optimisations (event-name propagation, registry lookup batching, lease/reap).

---

## 15. Observability

Set up via `otelkit` at boot. Exporters use OTLP/gRPC for traces, metrics and logs, and `slog` is bridged to OTel logs. The tracer uses parent-based ratio sampling (`otel.traces_sampler_arg`), and runtime metrics are enabled.

| Area | Instrumentation |
|---|---|
| HTTP | `httpkit.Handler` (otelhttp) around the mux |
| Socket.IO | `wskit` connection opened/closed metrics, per-event spans/metrics, delivery spans in `LocalDispatcher` |
| gRPC | `grpckit` client instrumentation on every peer connection |
| Redis | `rediskit` on the cache client and the routing pub/sub client |
| Kafka | Consume spans in the runner; spans on the sync producer |
| NATS | `natskit.Publish` / `natskit.Process` (trace propagation) |
| Async runner | One span per background task |
| Lanes | OTel metrics `socket_lane.*`: queue depth, wait / process latency, overflow, timeout, panic, active workers, abandoned handlers, abandon limit, paused, dropped on disconnect (per lane) |
| Notification buffer | OTel counters for buffered messages and flushes |
| Rate limiter | In-process atomic counters (deny, fail-open) plus sampled logs (`deny_log_sample_n`, `fail_open_log_sample_n`) |
| Routing | Trace ID carried in the envelope (`t`) and in miss reports; in-process counters (`routing/metrics`) |
| Logs | Structured `slog` with `logkit` attributes (component, user id, socket id, event) |

---

## 16. Open Questions / TODO

- **Lease release on shutdown:** `app.shutdown()` closes the cache Redis client before the deferred Wire cleanup runs the routing module's `leaseStore.Deregister`. That call uses the same (now closed) client and its error is discarded, so the node lease is likely left to expire (`lease_ttl`) rather than being released. This is inferred from code order and was not observed at runtime.
- **Disconnect cleanup on shutdown:** it is not verified whether `io.Close` fires the per-socket `disconnect` handlers (routing deregister, NATS offline) before Redis/NATS are closed.
- **No readiness semantics on `/health`:** it always returns `200 ok` and checks no dependencies. Compose has no healthcheck.
- **Push notifications are a placeholder:** `infrastructure/notification/push` only logs. The gateway both produces and consumes `send-notification`; whether other services participate in this topic is not determinable from this repo.
- **Kafka at-most-once semantics:** handler errors and panics still commit the offset (no retry, no DLQ). For the AppendBatch-based consumers (`user-contacts-updated`, `signal-keys.events` logout actions), a persist failure loses the event.
- **Unused / leftover configuration:**
  - `socketio.adapter_channel_prefix` is required by validation but unused (no Socket.IO Redis adapter).
  - `device_replay.batch_size` is validated but not read.
  - `server.run_mode` is not used beyond validation.
  - `ratelimit.user_id_header` / `real_ip_header` have no consumers.
- **Stale supplementary docs:** `docs/environment.md` still describes a `.env` / Viper-style env-var model, whereas config is YAML + Vault (§8).
- **Production topology** (Vault contents, broker credentials, ingress / upstream gateway that injects the identity headers) is environment-supplied and not in this repo.
