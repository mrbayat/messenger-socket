# Socket.IO WebSocket Gateway — Architecture Document

**Service:** `socket-gateway-service` (`new-apigateway-socket`)
**Role:** Real-time WebSocket edge for a messenger platform — direct messages, typing, presence, device-sync, and WebRTC call signaling.
**Runtime shape:** Horizontally scaled — **multiple instances** behind a load balancer, fronted by the APISIX API gateway.
**Transport library:** [`github.com/zishang520/socket.io/v2`](https://github.com/zishang520/socket.io) (a Go port of Socket.IO v4 / Engine.IO), with the `socket.io-go-redis` cluster adapter.

> This document is grounded entirely in the source. Every non-obvious claim cites `file:line`. It separates **how it works today (factual)** from **assessment (strengths/weaknesses)**. Where the code could not settle a question, that is stated explicitly.

---

## Table of contents

- [A. Architecture overview](#a-architecture-overview)
- [B. Connection lifecycle](#b-connection-lifecycle)
- [C. Socket / Room / Namespace / Event management](#c-socket--room--namespace--event-management)
- [D. Multi-instance / horizontal scaling](#d-multi-instance--horizontal-scaling)
- [E. Error handling, reconnect, disconnect, failure scenarios](#e-error-handling-reconnect-disconnect-failure-scenarios)
- [F. Memory leaks & resource management](#f-memory-leaks--resource-management)
- [G. Race conditions & concurrency](#g-race-conditions--concurrency)
- [H. Security](#h-security)
- [I. Integration with other services](#i-integration-with-other-services)
- [J. Observability](#j-observability)
- [Report 1 — Strengths](#report-1--strengths)
- [Report 2 — Architectural problems & risks](#report-2--architectural-problems--risks)
- [Report 3 — Anti-patterns](#report-3--anti-patterns)
- [Report 4 — Design improvement recommendations](#report-4--design-improvement-recommendations)
- [Report 5 — Production & high-scale solutions](#report-5--production--high-scale-solutions)
- [Report 6 — Prioritized proposed changes](#report-6--prioritized-proposed-changes)
- [Verdict](#verdict)

---

## A. Architecture overview

### A.1 Layering (Clean Architecture)

The service follows a Clean-Architecture ring model wired at compile time with Google Wire (`cmd/gateway/wire.go`, generated `wire_gen.go`).

```
cmd/gateway/                      Composition root: main.go, app.go, providers.go, wire.go
internal/
  domain/                         Entities, value objects, port-facing constants (event names, room names) — no vendor deps
  application/
    port/                         Outbound interfaces (Emitter, Cache, RoomJoiner, *Client, AsyncRunner, KafkaPublisher…)
    socketsession/                Session store + auth validator + header→session builder (permanent auth primitives)
    usecase/<event>/              Per-event use cases (e.g. disconnect, heartbeat)
    service/<feature>/            ~80 orchestration services + validators
    messaging/<topic>/            Kafka topic handlers (inbound from other services)
  interfaces/socketio/            DELIVERY ring — the WebSocket edge
    handler/                      Registrar interface + Install() + 37 per-event handlers + recovery wrapper
    hello/                        Connect-time auth hook (OnConnect)
    ratelimit/                    Per-socket rate-limit middleware
  infrastructure/
    socketio/                     Socket.IO server, emitters, Redis adapter, room joiner
    messaging/kafka/              Sarama consumer runner + producers
    cache/redis/                  App Redis client (go-redis v7)
    cassandra/                    Durable device-event log + checkpoints
    grpc/                         Outbound gRPC clients (presence, account, groups, media) with retry + breaker
    async/                        Bounded fire-and-forget worker pool
    ratelimit/                    Tiered (L1 in-memory + L2 Redis Lua) limiter
    config/                       Viper env config
pkg/logger/                       Dependency-free key=value stdout logger
```

The WebSocket layer lives in `internal/interfaces/socketio` (delivery) on top of `internal/infrastructure/socketio` (transport). **Domain and use-case layers never import Socket.IO types** — handlers translate wire frames into use-case calls; the `port.Emitter` / `port.RoomJoiner` interfaces keep the transport swappable.

### A.2 Entry points

- **HTTP/WebSocket:** one `http.Server` mounting the Socket.IO handler at the configured path (`internal/infrastructure/socketio/server.go:64-77`). This is the **only** route on the mux — there is no `/health` or `/metrics` route (see §J).
- **Kafka consumer:** one `sarama.ConsumerGroup` consuming events pushed by other services (`internal/infrastructure/messaging/kafka/runner.go`).
- Both run under a single `errgroup` (`cmd/gateway/app.go:144-149`); a SIGINT/SIGTERM cancels the shared context and triggers ordered shutdown (`cmd/gateway/main.go:39-77`).

### A.3 High-level component diagram

```mermaid
flowchart TB
    subgraph clients[Clients - mobile / web]
      C1[Socket.IO client]
    end

    subgraph apisix[APISIX API Gateway]
      AX[Verifies JWT, injects X-User-Id / X-Device-Id / X-User-Role / X-Real-Ip / X-Token-Expire-Time headers]
    end

    subgraph gw[Gateway instance N of many]
      SRV[socketio.Server - engine.io + socket.io v4]
      INST[handler.Install: connection listener]
      HELLO[hello.OnConnect - connect auth]
      AUTH[s.Use auth guard - per event]
      RL[ratelimit middleware - per event]
      REG[37 event Registrars - s.On per event]
      DISC[disconnect handler]
      SESS[(SocketSessionStore - in-memory map)]
      EMIT[Emitter / DeviceEventEmitter]
      ASYNC[AsyncRunner - bounded pool]
    end

    subgraph shared[Shared infrastructure]
      RADAPT[(Redis v9 - Socket.IO adapter Pub/Sub)]
      RCACHE[(Redis v7 - seq / acks / presence / callstate / ratelimit L2)]
      KAFKA[(Kafka topics)]
      CASS[(Cassandra - device_events durable log)]
      GRPCP[gRPC user_presence / account / groups / media]
    end

    C1 -->|WebSocket upgrade| AX --> SRV
    SRV --> INST --> HELLO --> AUTH --> RL --> REG
    REG --> DISC
    HELLO --> SESS
    AUTH --> SESS
    REG --> EMIT
    REG --> ASYNC
    EMIT <-->|broadcast fan-out| RADAPT
    ASYNC --> GRPCP
    REG --> RCACHE
    KAFKA -->|inbound push| REG
    REG --> CASS
```

---

## B. Connection lifecycle

### B.1 Registration

A **single** `connection` listener is installed once on the default namespace `/` at boot by `handler.Install` (`internal/interfaces/socketio/handler/registrar.go:117`), invoked from `app.registerHandlers()` (`cmd/gateway/app.go:199-209`). Everything below happens inside that per-connection callback.

### B.2 Step-by-step

| # | Step | Code |
|---|------|------|
| 1 | **Connect** — library fires `connection`; `socketID := string(s.Id())` captured once, closed over by all hooks | `registrar.go:117-127` |
| 2 | **Authenticate (connect-time)** — `hello.OnConnect` builds the session from gateway-injected headers, stores it, joins 3 rooms, or `s.Disconnect(true)` on any invalid header | `registrar.go:135`, `hello/hello.go:56-96` |
| 3 | **Install per-event auth guard** — `s.Use(...)` re-validates the stored session (identity + token expiry, 2-tier grace) before every event | `registrar.go:165-204` |
| 4 | **Install rate-limit middleware** — identity bound once from the stored session; never re-read from payloads | `registrar.go:211-226`, `ratelimit/middleware.go:44-75` |
| 5 | **Install disconnect hook** — `s.On("disconnect")` → `disconnectHandler.Handle(socketID)` then `sessionStore.Delete(socketID)` | `registrar.go:236-252` |
| 6 | **Bind 37 event registrars** — each calls `s.On(eventName, listener)` once | `registrar.go:254-257` |
| 7 | **Install NOT_FOUND hook** — `s.OnAny` emits a `NOT_FOUND` envelope for unregistered event names | `registrar.go:265-281` |
| 8 | **Active** — inbound events flow through auth → rate-limit middleware, then the specific listener | — |
| 9 | **IDENTIFY (client-initiated, optional)** — reads the already-stored session, marks device online, emits `IDENTIFY_ACK` (device list + protocol config), fires background presence registration + cache warm-up + device-sync | `identify/identify.go:236-489` |
| 10 | **Disconnect** — see §B.4 | `registrar.go:236-252` |

Note the two-phase model: **`hello.OnConnect` is the real authentication** (server-initiated, at connect). **`IDENTIFY` is not authentication** — it only reads the stored session and performs presence/sync side effects (`identify/identify.go:1-11`, `:286-295`).

### B.3 Per-connection state — what is created, where, when released

| State | Created | Storage | Released on disconnect? |
|-------|---------|---------|--------------------------|
| `UserSessionData` | `hello.OnConnect` → `store.Set` (`hello/hello.go:78`) | **In-memory** `map[string]UserSessionData` + `sync.RWMutex`, keyed by socket id (`socketsession/store.go:72-83`) — **per-instance, socket-local** | Yes — `sessionStore.Delete` (`registrar.go:251`) |
| Personal room `user:room:{uid}` | `hello.go:85` | Socket.IO adapter (Redis) | Yes — `leaveRoom` (`disconnect/handler.go:182`) + library teardown |
| Device room `user:room:{uid}:device:{did}` | `hello.go:86` | Socket.IO adapter | Yes — `leaveRoom` (`disconnect/handler.go:183`) |
| Device-event room `device:{did}` | `hello.go:87` | Socket.IO adapter | Only via library auto-teardown (not explicitly left) |
| Chat room `direct:chat:room:{chatID}:{uid}` | `CHAT_JOIN` use case | Socket.IO adapter | Library teardown |
| Online-devices Redis SET member | IDENTIFY async `AddDevice` (`identify.go:321-329`) | Redis **with TTL** (`SAddWithExpireBatch`, refreshed each IDENTIFY — `useronlinedevices/service.go`) | Yes — `RemoveDevice` (`disconnect/handler.go:154`); **TTL self-heals a crash** |
| Admin-online-device key | IDENTIFY async `Track` (mobile only) | Redis, **30-min TTL** (`identify.go:337`) | Yes — `Untrack`; TTL reaps ungraceful case |

**Key fact:** there are **no per-socket goroutines or timers** in application code. The heartbeat is client-driven — the server only replies (`heartbeat_handler.go:30-35`). All background work goes to a shared bounded pool (`async.Runner`). This eliminates the most common WebSocket leak class.

### B.4 Disconnect & cleanup

```
s.On("disconnect") {
    disconnectHandler.Handle(socketID)  // reads session, captures fields, does cleanup
    sessionStore.Delete(socketID)       // erases the in-memory entry
}
```

`disconnect/handler.go:119-223`: reads the session (returns early if absent), then — best-effort, errors logged & swallowed — `RemoveDevice` (Redis, sync), admin `Untrack` (sync, mobile only), leaves personal + user-device rooms, submits a Cassandra `Checkpoint` and a gRPC `DeviceOffline` to the async pool.

**Ordering is load-bearing:** `Handle` must run *before* `Delete`, else `Get` returns `(zero,false)` and cleanup silently no-ops (`registrar.go:243-249`, `disconnect/handler.go:12-25`). Async closures capture `userID`/`deviceID` into locals *before* submitting and use the runner's `taskCtx`, so they survive the imminent `Delete` and the handler's context cancellation.

### B.5 Lifecycle diagram

```mermaid
sequenceDiagram
    participant C as Client
    participant AX as APISIX
    participant S as Socket.IO server
    participant H as hello.OnConnect
    participant ST as SessionStore (in-mem)
    participant RA as Redis adapter (rooms)
    participant ID as IDENTIFY handler
    participant AR as AsyncRunner
    participant P as gRPC presence

    C->>AX: WS upgrade (+ JWT)
    AX->>S: upgrade + X-* claim headers
    S->>H: connection event
    H->>H: BuildSessionFromHeaders (validate 7 headers)
    alt invalid headers
        H-->>C: Disconnect(true) (silent)
    else valid
        H->>ST: Set(socketID, session)
        H->>RA: Join personal + device + device-event rooms
    end
    C->>S: IDENTIFY (lastDeviceEventSeq)
    S->>ID: guard(auth) -> handler
    ID->>ST: Get(socketID)
    ID->>AR: AddDevice (Redis SET), DeviceOnline (gRPC)
    AR->>P: DeviceOnline
    ID-->>C: IDENTIFY_ACK (profile, config, other devices)
    Note over C,S: active — events flow through auth + rate-limit guards
    C--xS: disconnect (client close / transport / ping timeout)
    S->>ST: (disconnect hook) Handle then Delete
    ST->>AR: Checkpoint (Cassandra), DeviceOffline (gRPC)
    AR->>P: DeviceOffline
```

---

## C. Socket / Room / Namespace / Event management

### C.1 Namespace

Everything runs on the **single default namespace `/`** (`emitter.go:116-118`, `room/joiner.go:39`). Custom namespaces are not used.

### C.2 Inbound vs outbound channel model (asymmetric)

- **Inbound (client→server):** one **distinct Socket.IO event name per handler**. Each `Registrar.Bind` calls `s.On(eventName, listener)` (`registrar.go:71-79`), so dispatch uses Socket.IO's native event-name routing.
- **Outbound (server→client):** every frame is multiplexed onto the **single `"message"` channel**; the real type lives inside the envelope's `event` field (`emitter.go:14-16`, `domain/event/events.go:11-20`). Error frames use exactly `BAD_REQUEST` / `ACCESS_DENIED` / `NOT_FOUND` / `INTERNAL_SERVER_ERROR` with an always-empty payload (`domain/event/events.go`).

### C.3 Rooms

Room names are centralized (hardcoding elsewhere forbidden — `domain/chat/room/names.go:1-9`):

| Function | Format | Scope | Joined |
|----------|--------|-------|--------|
| `UserPersonal(uid)` | `user:room:{uid}` | per-user (all devices) | connect (`hello.go:85`) |
| `UserDevice(uid,did)` | `user:room:{uid}:device:{did}` | per-device | connect (`hello.go:86`) |
| `deviceevent.DeviceRoom(did)` | `device:{did}` | per-device substrate | connect (`hello.go:87`) |
| `DirectChat(chatID,uid)` | `direct:chat:room:{chatID}:{uid}` | per (chat, **user leg** — not shared) | `CHAT_JOIN` use case |
| `GroupChat(groupID)` | `group:chat:room:{groupID}` | one shared room per group | server-push |
| `Call(callRoomID)` | `call:room:{callRoomID}` | per call | `CALL_JOIN` |

Joins/leaves go through `port.RoomJoiner` → `room.Joiner` using a "socket-id room" indirection: `io.Of("/").In(Room(socketID)).SocketsJoin(Room(roomName))` (`room/joiner.go:32-74`), which the Redis adapter routes cluster-wide.

> **Security-relevant design:** direct-chat rooms are keyed on the **session** user (`room.DirectChat(chatID, requesterID)` where `requesterID = session.UserID`), so a client cannot join a room that would receive another user's messages. `CHAT_JOIN` also rejects non-direct chat types (group rooms are server-managed).

### C.4 Event catalog (37 inbound handlers)

- **Lifecycle/auth:** `HEARTBEAT`, `IDENTIFY`, `auth:access-token:resume` (+ the connect-time `hello` hook and `disconnect`, which are not registrars).
- **Chat:** `CHAT_JOIN`, `CHAT_LEAVE`, `user:presence:update`.
- **Typing:** `CHAT_TYPING_START`, `CHAT_TYPING_END`.
- **Direct message + acks:** `DIRECT_MESSAGE_SEND`, `EDIT_DIRECT_MESSAGE`, `DIRECT_MESSAGE_DELIVERED_ACK`, `DIRECT_MESSAGE_SEEN_ACK`, `DIRECT_MESSAGE_DELETE_FOR_ME_SYNC`, `DIRECT_MESSAGE_DELETE_FOR_EVERYONE_SYNC`, `DIRECT_MESSAGE_CLEAR_SYNC`, `DIRECT_MESSAGE_DELETE_CHAT_SYNC`.
- **Pin/archive:** `PIN_CHAT_SYNC`, `ARCHIVE_CHAT_SYNC`.
- **Device query:** `GET_MY_DEVICES`, `GET_MY_FULL_DEVICES` (admin), `GET_USER_DEVICES`.
- **Device sync/bootstrap (6):** `DEVICE_SYNC_NEXT`, `sync:device:request_bootstrap`, `sync:device:bootstrap:accepted`, `sync:device:bootstrap:batch`, `sync:device:bootstrap:data:ack`, `sync:device:bootstrap:session:info`.
- **Call signaling (11):** `call:start`, `call:reject`, `call:accept`, `call:join`, `call:create:webrtc`, `call:connect:webrtc`, `call:produce`, `call:consume`, `call:get:producers`, `call:mute`, `call:leaved`.

### C.5 Representative event flow — `DIRECT_MESSAGE_SEND`

```mermaid
sequenceDiagram
    participant C as Sender client
    participant G as Auth+RateLimit middleware
    participant H as directmessagesend handler
    participant ST as SessionStore
    participant B as UserBlock service
    participant E as Emitter (adapter)
    participant R as Receiver devices (any node)

    C->>G: DIRECT_MESSAGE_SEND {chatId, receiverUserId, envelopes[]}
    G->>H: allowed
    H->>H: decode + validate (structure/enum/caps)
    H->>ST: Get(socketID) -> sender identity (server-authoritative)
    H->>H: assign server UUIDv7 messageId + server timestamp
    H->>B: IsBlocked(sender, receiver)  (fail-OPEN on error)
    alt blocked
        H-->>C: ack + sender-device sync (receiver skipped)
    else not blocked
        H-->>C: ack
        H->>E: async fan-out to receiver device rooms + sender's other devices
        E-->>R: message (Redis adapter routes to owning node)
    end
```

Facts: the sender identity comes from the stored session, never the payload (`directmessagesend/handler.go:188-193`); the server assigns the message id and timestamp (overriding client values); the block check **fails open** on error (`:229-232`); there is **no server-side persistence on the send path** — durability is the device-event substrate's job (Kafka→Cassandra), and offline delivery is handled by replay on reconnect.

---

## D. Multi-instance / horizontal scaling

This service is designed to run as **N instances**. Cross-instance correctness was the primary focus of this review.

### D.1 The Socket.IO Redis adapter IS wired (cross-node delivery works)

**Confirmed by tracing the production wiring:**

```go
// cmd/gateway/wire_gen.go:199-208
redisAdapter, cleanup5, err := adapter.New(ctx, redisConfig, socketIOConfig)  // go-redis v9 + PING
adapterConstructor := provideAdapterConstructor(redisAdapter)                  // a.Builder()
server := socketio.NewServer(appConfig, socketIOConfig, adapterConstructor)    // adapter != nil
```

`NewServer` calls `opts.SetAdapter(adapter)` when the constructor is non-nil (`server.go:58-60`). The in-memory (single-node) path is only taken when `adapter == nil`, which the production graph never does. The adapter subscribes all instances to a common Redis Pub/Sub channel set keyed by `SOCKETIO_ADAPTER_CHANNEL_PREFIX` (required non-empty — `config/socketio_config.go:55-56`).

**Therefore an `Emit` on instance A reaches sockets on instance B.** Every emitter and the room joiner go through the default-namespace broadcast operator, which the adapter fans out cluster-wide — never through a local socket map (`emitter.go:35-111`, `device_event_emitter.go:53-61`, `room/joiner.go:32-74`).

**Two Redis clients, intentional:** go-redis **v7** for the application cache (presence/acks/sequences/call-state/rate-limit L2) and go-redis **v9** owned exclusively by the Socket.IO adapter. Both dial the same `RedisConfig`; no protocol conflict (`adapter/redis_adapter.go:6-9`).

### D.2 Inbound (Kafka) delivery across nodes

When another service pushes an event (e.g. presence change, a delivered message), a Kafka topic handler emits through the Emitter/DeviceEventEmitter → adapter → the owning node. Example — `user-presence` handler resolves subscriber **socket IDs** from a shared Redis SET (`presence:subs:{userID}`) then `EmitToSocket` per socket; the adapter routes each to whichever node holds it (`application/messaging/userpresence/handler.go:141-174`). The direct-message dispatcher fans out to `device:{deviceID}` rooms via the adapter — "No per-node runtime state is consulted" (`service/eventdispatcher/dispatcher.go:380-400`).

### D.3 Shared vs per-instance state

| Component | Storage | Cross-instance safe? |
|-----------|---------|----------------------|
| Socket.IO room membership & broadcast | Redis adapter (v9 Pub/Sub) | ✅ cluster-routed |
| Session (`SocketSessionStore`) | **in-memory**, socket-local | ✅ for WebSocket (a socket lives on one instance); ⚠️ only breaks under HTTP long-polling **without** sticky LB |
| Device sequence (`device_seq:{did}`) | Redis `INCR` | ✅ globally monotonic |
| Ack idempotency (delivered/seen) | Redis `HSETNX` + `HEXPIRE` | ✅ dedups across a user's devices on different nodes |
| Presence (online-devices SET, subscriber SET, last-seen) | Redis + authoritative gRPC `user_presence` | ✅ shared |
| Call state | Redis JSON + member SET, TTL | ✅ shared |
| Rate-limit L2 token bucket | Redis Lua (authoritative) | ✅ global cap |
| Rate-limit L1 lease cache | in-memory, 256 shards, over Redis L2 | ✅ bounded over-permit (≤ B × instances), never violates global cap |
| Device-event durable log | Cassandra `device_events` (PK `device_id, device_seq`) | ✅ any node serves replay |
| gRPC conn pool / circuit breakers / Kafka client | in-memory | ✅ correctly per-instance |

**No incorrectly-per-instance shared state was found.** `sync.Map` is used nowhere; every piece of state another instance needs is externalized to Redis/Cassandra/gRPC.

### D.4 Load-balancer / sticky-session requirement

- **WebSocket** connections are inherently pinned to one instance for their lifetime — no per-request sticky cookie is needed once the upgrade lands. `SOCKETIO_TRANSPORT_WEBSOCKET_ONLY=true` is the default (`.env.example:41`), which sidesteps polling entirely.
- **If HTTP long-polling is ever enabled**, the LB **must** use sticky sessions; otherwise a poll landing on a non-owning node finds no in-memory session and the socket is defensively disconnected (`identify.go:291-295`). This is the single deployment assumption to enforce.

### D.5 Multi-instance topology

```mermaid
flowchart TB
    LB[APISIX / L4-L7 LB - sticky for polling; WS pins naturally]
    C1[clients] --> LB

    LB --> GA
    LB --> GB
    LB --> GN[Gateway C ...]

    subgraph GA[Gateway A]
      A1[SocketSessionStore - in-mem]
      A2[L1 lease cache - in-mem]
    end
    subgraph GB[Gateway B]
      B1[SocketSessionStore - in-mem]
      B2[L1 lease cache - in-mem]
    end

    GA <-->|Pub/Sub broadcast| RAD[(Redis v9 adapter)]
    GB <-->|Pub/Sub broadcast| RAD
    GA <-->|seq/acks/presence/callstate/L2| RC[(Redis v7 cache)]
    GB <-->|seq/acks/presence/callstate/L2| RC
    KA[(Kafka - shared consumer group)] -->|partitions split across instances| GA
    KA --> GB
    GA --> CAS[(Cassandra device_events)]
    GB --> CAS
    GA --> GP[gRPC user_presence - authoritative]
    GB --> GP
```

---

## E. Error handling, reconnect, disconnect, failure scenarios

- **Panic recovery:** `WithErrorRecovery` is the single `recover()` site; it emits `INTERNAL_SERVER_ERROR` and keeps the event loop alive (`recovery.go:72-120`). It wraps **33 of 37** handlers; `chatjoin`, `chatleave`, `chattypingstart`, `chattypingend`, `userpresenceupdate`, and `heartbeat` are **not** wrapped (documented TODO — `recovery.go:65-71`). The async pool and Kafka runner have their own independent `recover()` (`async/runner.go:107-120`, `kafka/runner.go:194-211`).
- **Reconnect:** driven by the client. `IDENTIFY_ACK` ships the client's reconnect backoff policy (initial delay, max delay, multiplier, jitter, max attempts) plus a jittered heartbeat interval (`identify.go:118-133, 389-403`). The server holds no reconnect state; on reconnect the client re-sends `IDENTIFY` with its `lastDeviceEventSeq`, and the device-sync hook replays missed events from Cassandra (`identify.go:481-487`).
- **Half-open connections:** Engine.IO ping/timeout (`PingInterval`/`PingTimeout`, validated `timeout < interval` — `socketio_config.go:36-48`) detects dead peers and synthesizes the same `disconnect` event, so cleanup is uniform for graceful and abnormal closes.
- **Graceful shutdown:** SIGINT/SIGTERM → `errgroup` ctx cancel → Socket.IO + Kafka stop; then `shutdown()` closes in reverse dependency order — Socket.IO server → adapter → **async runner (drain)** → gRPC manager → Kafka consumer → producers → Redis → Cassandra (`app.go:160-190`), bounded to 30 s (`main.go:64-77`). The ordering is deliberate: stop accepting WS traffic before draining the async pool so queued `DeviceOffline`/checkpoint tasks finish (`app.go:155-159`).
- **Backpressure:**
  - *Async pool* — bounded buffered channel, **non-blocking drop-on-full** (`async/runner.go:75-84`). Dropped tasks are `DeviceOffline`/`DeviceHeartbeat`/`Checkpoint` — best-effort, recovered by the next heartbeat/IDENTIFY.
  - *Kafka* — synchronous per-partition consume (Strategy A): a slow handler slows consumption instead of growing an internal queue, preserving order and giving natural backpressure (`kafka/runner.go:145-186`).
- **Partial dependency failure:** presence gRPC, Redis SADD, checkpoint, block-check all fail **soft** (log + swallow), so a downstream blip never fails the socket. The trade-off is silent degradation (see §J and Report 2).

---

## F. Memory leaks & resource management

**Assessment: strong.** The design avoids the classic WebSocket leak sources.

- **No per-socket goroutines/timers.** Heartbeat is client-driven; all background work uses one shared bounded pool (`async/runner.go`). Nothing spawns a goroutine or timer tied to a connection.
- **Session map** entry is deleted on every disconnect, including abnormal (`registrar.go:236-252`); the store is explicitly documented as needing this cleanup to avoid unbounded growth (`store.go:8-21`).
- **Rooms** are left explicitly on disconnect and also auto-cleaned by the library when the socket object is destroyed. (Minor asymmetry: the `device:{did}` room joined at connect is not explicitly left — relies on library teardown; not a leak.)
- **Redis presence SETs** have TTLs (online-devices via `SAddWithExpireBatch` refreshed each IDENTIFY; admin key 30-min TTL), so even a `SIGKILL`/OOM self-heals rather than orphaning presence forever.
- **Ack markers** (`messageacktracker`) and **L1 lease cache** are keyed by logical entity, not by connection, and both self-bound (HEXPIRE TTL; per-shard eviction + background sweeper) — they do not grow with connection churn.

**Minor caveat:** the L1 sweeper goroutine has a `Stop()` that `app.shutdown` never calls (`app.go:160-190`) — harmless at process exit, a small lifecycle asymmetry.

### Resource lifecycle summary

| Structure | Released on normal disconnect | Released on abnormal disconnect | Leak risk |
|-----------|-------------------------------|----------------------------------|-----------|
| Session map entry | ✅ `Delete` | ✅ same hook | Low |
| Rooms | ✅ leave + teardown | ✅ teardown | Low |
| Online-devices SET member | ✅ `RemoveDevice` | TTL self-heals on crash | Low |
| Admin key | ✅ `Untrack` | 30-min TTL | Low |
| Async pool / L1 cache / ack markers | N/A (not per-socket) | N/A | None (bounded) |

---

## G. Race conditions & concurrency

- **Session store — correct.** `sync.RWMutex`; values copied on `Set`/`Get` (no pointer escape); `Delete` idempotent. `UpdateTokenExpireTime` is **present-only** — it won't resurrect a just-deleted entry, closing the read-modify-write race the token-resume flow could otherwise hit (`store.go:72-131`).
- **Cleanup vs in-flight events — mitigated.** Handlers capture identity into locals *before* submitting async work and use the runner's `taskCtx`; in-handler `Get` after a racing `Delete` hits a defensive `!ok` branch. No use-after-delete, no resurrection (`disconnect/handler.go:132-136`, `directmessagesend/handler.go:188-191`).
- **DeviceOnline / DeviceOffline ordering — REAL race (Medium).** `DeviceOnline` (IDENTIFY), `DeviceHeartbeat`, and `DeviceOffline` (disconnect) are all submitted to the **same unordered worker pool** (`async/runner.go:75-96`). A connect-then-immediately-disconnect, or a heartbeat queued just before disconnect, can land `DeviceOnline`/`DeviceHeartbeat` at the presence service **after** `DeviceOffline` → a disconnected device left marked online. There is no per-device sequence/fence; the presence service's independent timeout is the only backstop (bounded also by the online-devices SET TTL).
- **Ack idempotency — correct.** `MarkFirstBatch` uses a single-key Lua `HSETNX` loop so two devices cannot both win "first" (`messageacktracker/tracker.go:47-62,139-176`).
- **L1 lease cache — correct.** 256 shards, per-shard `RWMutex` for lookup, atomic CAS for consume; bounded overshoot documented.
- **Event-dispatcher fan-out — minor.** One goroutine per device per event, plus a detached persistence goroutine per device, with **no concurrency cap** (`eventdispatcher/dispatcher.go:301-366,417-439`). Bounded in practice by the synchronous Kafka consume loop, but a many-device fan-out bursts unbounded goroutines — worth a semaphore before scale.

---

## H. Security

### H.1 Trust model — gateway-injected identity

Authentication is performed **upstream by APISIX**, which verifies the JWT and injects verified claims as handshake headers. This service **does not validate JWTs at connect** — it trusts and structurally validates the headers (`hello/hello.go:1-9`, `socketsession/data.go:1-13,112-157`): `X-User-Id` must be a valid **UUIDv7**, `X-User-Role ∈ {user.mobile,user.web}`, `X-Platform-Id ∈ {Android,Web}`, `X-Token-Expire-Time` not already past, and `X-Device-Id`/`X-User-Display-Name`/`X-Real-Ip` non-empty. Per-event middleware re-validates the in-memory session including a two-tier token-expiry grace (`auth.go:100-123`, `registrar.go:165-204`).

### H.2 Strengths

- **Actor identity is never client-supplied** — sender/requester always come from `session.UserID`, not the payload (`directmessagesend/handler.go:192`, chatjoin, seen-ack `receiverUserID := session.UserID`).
- **Rooms are identity-scoped** — a client cannot join a room that would receive another user's messages (§C.3); group rooms are server-managed.
- **Token-resume is hardened** — HS256-pinned (`WithValidMethods` + method assertion, defeating `alg=none`/RS↔HS confusion), `exp` required, fail-closed on empty secret, and **ownership-checked** against the stored session (mobile-only) (`jwt/mobile_access_verifier.go:36,82-94`, `resumeaccesstoken/usecase.go:57-81`). It is the only auth-bypass event, and it re-verifies before acting.
- **Rate limiting** is per-event + per-user + per-IP safety-net, token-bucket L1/L2, identity from session, and disconnects on missing identity by default (`ratelimit/middleware.go`, `registrar.go:220-225`).
- **No sensitive fields leak** — `IDENTIFY_ACK` exposes only `UserID`; `Role`/`RealIP` stay server-internal.

### H.3 Gaps

1. **The whole model rests on network isolation (High if unenforced).** There is **no proof-of-origin** that a request came from APISIX — no mTLS, no shared secret, no signed header. If a client can reach the service directly, it sets `X-User-Id`/`X-User-Role` itself and **fully impersonates any user**; `BuildSessionFromHeaders` accepts any well-formed headers. Nothing in the code enforces this — it must be guaranteed at the network layer.
2. **Seen/Delivered-ack receipt forgery (Medium).** The ack fan-out target is the **client-supplied** `payload.SenderID`, used directly to resolve target devices (`directmessageseen/dispatcher.go:73-118` via `GetOtherUserDeviceIDs(in.SenderID, …)`; same shape in delivered-ack). There is no check that `SenderID` ever messaged this user in `payload.ChatID`. A client can emit `DIRECT_MESSAGE_SEEN_ACK`/`..._DELIVERED_ACK` with an arbitrary `senderId`/`chatId`/`messageIds` and inject fabricated "seen/delivered" receipts into any user's device rooms (bounded only by rate limits).
3. **Validators are structural only — no authorization (Medium).** Every `*validator` checks required fields and batch caps but performs **no membership/participation authorization** (e.g. `directmessagevalidator/validator.go:98-165`). DM *send* is partly guarded by the block-list check — but that **fails open** on block-service error (`directmessagesend/handler.go:229-232`); ack/notification paths have no such guard (see #2).
4. **CORS may be `*` with credentials (Low).** `buildCorsOptions` sets `Origin:"*"` while honoring `CORSAllowCredentials` (`server.go:136-147`) — less impactful given header-based auth, but worth locking down.

---

## I. Integration with other services

```mermaid
flowchart LR
    subgraph gw[Gateway instances]
      EM[Emitter / DeviceEventEmitter]
      KC[Kafka consumer runner]
      GC[gRPC clients]
    end

    EM <-->|broadcast Pub/Sub| RA[(Redis v9 adapter)]
    GC -->|DeviceOnline/Offline/Heartbeat, IsUserOnline| PS[gRPC user_presence - authoritative]
    GC --> ACC[gRPC user_account]
    GC --> GRP[gRPC group_chat]
    GC --> MED[gRPC media]

    KAF[(Kafka - 12 topic handlers, shared group)] -->|consume once/group| KC
    KC -->|emit via adapter| EM
    KC -->|persist async| CAS[(Cassandra device_events)]
    EM --> RC[(Redis v7 - seq / acks / presence / callstate / ratelimit L2)]
```

- **Redis (adapter, v9):** Pub/Sub substrate that makes cross-node emit work.
- **Redis (cache, v7):** device sequences (atomic `INCR` — global monotonicity), ack idempotency (`HSETNX`), presence read-cache + subscriber/online sets, call state, rate-limit L2 (authoritative Lua token bucket), and the future session-store migration target.
- **Kafka (Sarama):** one **shared consumer group** (`KAFKA_CONSUMER_GROUP`, no per-instance suffix) → **competing consumers**: each message is consumed once per group, partitions split across instances (`kafka/runner.go:64,74`). 12 topic handlers subscribe to the union of topics.
  - **Delivery semantics:** offset is `MarkMessage`'d **after** the handler runs but **unconditionally** (even on error/panic), with auto-commit (~1 s). → at-least-once on crash (dup possible in the ~1 s window); **at-most-once for handler errors** (skipped, not retried). **No DLQ, no retry** — acknowledged TODO (`runner.go:172-183`).
  - **Ordering:** per-partition sequential; producer pins order with `Key = aggregateID`.
  - **Idempotency:** none consumer-side; producer idempotence on (`Idempotent=true`, `RequiredAcks=WaitForAll`, `MaxOpenRequests=1`).
  - **Producers:** both async (fire-and-forget) and sync (publish-confirmed, used by IDENTIFY cache-bootstrap).
- **Cassandra:** durable `device_events` log (PK `device_id, device_seq`, upsert-safe against Kafka redelivery) — the source of truth for **offline replay** on reconnect. Persistence from the event dispatcher is now **async and non-gating**: a crash after emit but before persist can leave a receiver holding an event that never landed in the durable log (documented, accepted trade-off — `eventdispatcher/dispatcher.go:24-33,417-439`).
- **gRPC:** `user_presence` is the authoritative cross-platform presence store; account/groups/media serve lookups and call signaling. Clients have retry + circuit-breaker interceptors.

---

## J. Observability

**What exists:**
- `pkg/logger` — dependency-free `timestamp [LEVEL] msg key=value…` lines to **stdout** (`logger/logger.go:40-64`). Connect/disconnect/auth events log `socket_id` + `user_id` + `device_id`.
- Rate-limit `AtomicMetrics` — lock-free counters + latency histogram with `Snapshot()` (`ratelimit/metrics_atomic.go`), plus sampled deny/fail-open logs.
- Startup health checks — serial per-dependency at boot (`app.go:112-132`).

**What is missing (facts):**
- **No metrics system.** No Prometheus/OTel/statsd in `go.mod`. `AtomicMetrics.Snapshot()` is never exposed.
- **No HTTP `/health`, `/readyz`, or `/metrics` endpoint.** The only route mounted is the Socket.IO path (`server.go:64-65`); `Mux()` is exposed but never used to add routes. `healthCheckAll` is **boot-only** — **Kubernetes liveness/readiness cannot poll this service.**
- **No log-level gating** — `logger.Debug` always prints (`logger.go:61`): a production firehose, no sampling, no env toggle.
- **No correlation/trace IDs** — every handler creates a fresh `context.Background()`; nothing threads a request/event/trace id through logs or gRPC.
- **Incident-critical counters are unimplemented** — pervasive `TODO(observability)` for async task drops/panics, Kafka handler errors/panics, heartbeat missing-session, blocked-send, ack duplicates. Async/Kafka panics/errors go to **`os.Stderr`**, bypassing the structured logger (`runner.go:116`, `kafka/runner.go:198-208`, `identify.go:414`).

**Assessment: this is the weakest dimension.** Single-connection tracing by grepping stdout for a `socket_id` works, but there is **no aggregate visibility** (connection count, event/error rate, async queue depth, drop count) and **no health endpoint for orchestration**. During an incident you cannot answer "how many connections / what's the error rate / is the async queue saturated" without parsing raw stdout.

---

## Report 1 — Strengths

1. **Genuinely built for horizontal scale.** The Redis adapter is wired for real; every emit/room op routes through it; all cross-instance state lives in Redis/Cassandra/gRPC. Cross-node delivery works. (§D)
2. **Clean layering & swappable transport.** Domain/use-case layers never see Socket.IO; ports (`Emitter`, `RoomJoiner`) isolate it. Adding an event is a mechanical 4-step recipe with no dispatcher change (`handler.go:1-13`).
3. **Leak-resistant connection model.** No per-socket goroutines/timers; client-driven heartbeat; disconnect cleanup runs uniformly for graceful and abnormal closes; presence SETs carry self-healing TTLs. (§F)
4. **Correct core concurrency.** RWMutex session store with copy-on-read, resurrection-proof `UpdateTokenExpireTime`, capture-by-value before async submit, atomic `HSETNX` ack dedup, sharded L1 cache over authoritative L2. (§G)
5. **Thoughtful trust boundary within its model.** Actor identity is server-authoritative (never from payload), rooms are identity-scoped, the resume flow is HS256-pinned and ownership-checked. (§H.2)
6. **Deliberate, documented shutdown ordering** and natural Kafka backpressure (synchronous per-partition consume). (§E)

---

## Report 2 — Architectural problems & risks

| # | Problem | Location | Technical explanation | Impact | Severity |
|---|---------|----------|-----------------------|--------|----------|
| 1 | **No proof-of-origin for injected identity** | `hello.go`, `socketsession/data.go:112-157` | Identity is trusted from `X-*` headers; no mTLS/shared-secret/signature proves the request came from APISIX | If the service is reachable directly, **any user can be impersonated** | **Critical** (if network isolation not enforced) |
| 2 | **No health/readiness/metrics endpoints & no metrics system** | `server.go:64-65`, `app.go:112`, `go.mod` | Only the Socket.IO path is mounted; health is boot-only; no Prometheus/OTel | k8s can't probe liveness/readiness; **zero runtime visibility** during incidents | **High** |
| 3 | **Kafka skip-on-error: no retry, no DLQ** | `kafka/runner.go:172-211` | Offset marked even on handler error/panic | **Silent message loss** for any failing handler (presence, device-events, notifications) | **High** |
| 4 | **Seen/Delivered-ack receipt forgery** | `directmessageseen/dispatcher.go:73-118`, delivered-ack analog | Fan-out target is client-supplied `SenderID`, unverified | A client can inject fake "seen/delivered" receipts into any user's devices | **Medium–High** |
| 5 | **Silent async task drops** | `async/runner.go:75-84` | Drop-on-full with no metric/log | Under load, `DeviceOffline`/`Heartbeat`/`Checkpoint` silently lost → ghost-online devices, un-checkpointed sequences | **Medium** |
| 6 | **DeviceOnline-after-Offline ordering race** | `async/runner.go`, `identify.go:450`, `disconnect/handler.go:203` | Unordered pool, no per-device fence | Disconnected device can be left marked online until presence timeout/TTL | **Medium** |
| 7 | **Panic recovery not universal** | `recovery.go:65-71` | 5 chat/typing/presence handlers + heartbeat unwrapped | A panic in those handlers is caught only by library-level recovery (if any); risk of dropped events or process instability | **Medium** |
| 8 | **No authorization in validators** | `*validator/*.go` | Structural checks only, no chat-membership check | Combined with #4, clients act on chats/senders they have no relationship with | **Medium** |
| 9 | **No log-level gating / no correlation IDs** | `logger.go:61`, handlers use `context.Background()` | Debug always prints; no trace id | Log-volume cost; hard to correlate a request across logs/gRPC | **Medium** |
| 10 | **Non-gating async persistence to Cassandra** | `eventdispatcher/dispatcher.go:417-439` | Emit no longer waits on persist | Crash between emit and persist drops an event from the durable replay log | **Medium** (accepted trade-off) |
| 11 | **Block-check fails open** | `directmessagesend/handler.go:229-232` | Block-service error → message delivered | Blocked sender can reach receiver during a block-service outage | **Low–Medium** (deliberate) |
| 12 | **Session store per-instance in-memory** | `store.go:50-75` | Fine for WebSocket; breaks under long-polling w/o sticky LB | Mis-deployment (polling + non-sticky) → auth-denied reconnects | **Low** (given `WEBSOCKET_ONLY=true`) |
| 13 | **CORS `*` with credentials possible** | `server.go:136-147` | Wildcard origin honored with credentials | Weakened browser-origin protection | **Low** |

---

## Report 3 — Anti-patterns

1. **stderr as an error sink.** Async pool, Kafka runner, IDENTIFY ack-fail, and recovery wrapper write to `os.Stderr` instead of the structured logger (`runner.go:116`, `kafka/runner.go:198-208`, `identify.go:414`, `recovery.go:84-111`). Incident-critical events bypass the log pipeline.
2. **Silent failure by default.** Drop-on-full (async), skip-on-error (Kafka), and several `log-and-swallow` paths degrade behavior without a metric or alert. Sound as a resilience *strategy*, an anti-pattern *without observability*.
3. **`context.Background()` everywhere in handlers.** No request/trace context is threaded (`registrar.go:135,178`, `heartbeat_handler.go:33`), forfeiting cancellation propagation and correlation.
4. **Trusting client-supplied routing keys.** `SenderID`/`ChatID` from the ack payload drive fan-out targets without authorization (#4/#8).
5. **Inconsistent cross-cutting application.** `WithErrorRecovery` wraps most but not all handlers — a partially-applied decorator is easy to forget for the next handler.
6. **`TODO(observability)` as the metrics strategy.** The counters that matter most in production are placeholders.

---

## Report 4 — Design improvement recommendations

All recommendations are additive; none require a redesign.

1. **Enforce APISIX origin.** Add mTLS between APISIX and the gateway, or a shared HMAC-signed header verified in `hello.OnConnect` before `BuildSessionFromHeaders`. Fail closed. (Report 2 #1)
2. **Add an ops HTTP surface.** On the existing `Mux()` (`server.go:87`): `/healthz` (process up), `/readyz` (dependency checks reusing `healthCheckAll`), `/metrics` (Prometheus). Register before `Start`. (Report 2 #2)
3. **Introduce a metrics facade.** A small `Metrics` port (mirror `internal/domain/ratelimit/metrics.go`) with a Prometheus adapter; instrument: connections gauge, event counter by name, handler error/panic counter, async queue depth + drop counter, Kafka handler error counter, presence-call outcomes. (Report 2 #2/#5/#9)
4. **Kafka reliability.** Add bounded retry with backoff and a DLQ topic; only commit the offset on success or after DLQ-park. (Report 2 #3)
5. **Authorize ack fan-out.** Derive the seen/delivered target from server state (the message's real sender for `chatId`) instead of the client's `SenderID`, or verify the relationship before fan-out. (Report 2 #4/#8)
6. **Fence presence ordering.** Attach a monotonic per-device sequence (reuse `device_seq` or a connect epoch) to `DeviceOnline`/`Heartbeat`/`Offline` so the presence service can ignore stale transitions. (Report 2 #6)
7. **Finish `WithErrorRecovery` coverage** for the 5 handlers + heartbeat; make it structurally impossible to bind a handler without it (e.g. wrap inside `Install`). (Report 2 #7)
8. **Observable degradation.** Route all stderr writes through `pkg/logger`; add log-level gating + an env toggle; add drop/skip counters. (Report 3 #1/#2, Report 2 #9)
9. **Thread a correlation id** from the handshake/first event through `context` into logs and gRPC metadata. (Report 2 #9)
10. **Lock down CORS** to an explicit allow-list when credentials are enabled. (Report 2 #13)

---

## Report 5 — Production & high-scale solutions

Concrete approaches for high concurrent-connection, multi-instance operation:

- **Connection scale & LB.** Keep `WEBSOCKET_ONLY=true`; front with an L4/L7 LB that preserves established WS connections (native for TCP). Tune OS limits (fd/ephemeral ports), Engine.IO ping cadence, and `SOCKETIO_MAX_HTTP_BUFFER_SIZE`. Publish a per-instance connection gauge to drive HPA on connection count, not just CPU.
- **Adapter scale.** The single Redis adapter is a fan-out hub — monitor Pub/Sub throughput; when it saturates, move to Redis Cluster / a sharded adapter or a streams-based adapter. Ensure the adapter Redis is HA (replica + Sentinel/Cluster) since it is now a delivery-critical dependency.
- **Graceful rolling deploys.** Add connection **draining**: on SIGTERM, deregister from the LB, stop accepting upgrades, emit a `server:shutdown` hint so clients reconnect elsewhere, then close after a drain window — instead of an abrupt `io.Close`. This avoids a reconnect thundering-herd on every deploy (the client backoff+jitter policy already helps).
- **Reliable inbound pipeline.** Kafka retry + DLQ (Report 4 #4); consider consumer-side idempotency keys for handlers that are not naturally idempotent; keep persistence gating configurable for events that must not be lost.
- **Presence correctness at scale.** Per-device fencing (Report 4 #6) plus the existing TTL self-heal; treat the gRPC presence service as authoritative and the gateway SETs as a fast cache.
- **Observability stack.** Prometheus scrape + Grafana dashboards (connections, event rate, error rate, async depth/drops, adapter Pub/Sub, Kafka lag), `/readyz` for k8s, and OTel tracing across gateway → gRPC → downstream. This is the prerequisite for operating at scale.
- **Backpressure visibility.** Keep drop-on-full (it protects the event loop) but export the drop counter and alert on it; size `ASYNC_RUNNER_QUEUE_SIZE`/`WORKERS` from measured load.

---

## Report 6 — Prioritized proposed changes

### Critical
- **C1. Enforce APISIX→gateway origin (mTLS or signed header).** Without it the entire auth model is bypassable; this is the one issue that can cause full account impersonation. *(Report 2 #1)*

### High
- **H1. Add `/healthz` + `/readyz` + `/metrics` and a metrics facade.** Operability and autoscaling depend on it; today the service is a black box to orchestration. *(Report 2 #2)*
- **H2. Kafka retry + DLQ; commit only on success/park.** Stops silent loss of presence/device-event/notification messages. *(Report 2 #3)*
- **H3. Authorize (or server-derive) seen/delivered-ack fan-out targets.** Closes the receipt-forgery vector. *(Report 2 #4)*

### Medium
- **M1. Instrument & alert async drop-on-full and Kafka skip counts.** Make silent degradation visible. *(Report 2 #5/#9)*
- **M2. Add per-device fencing to presence transitions.** Eliminates ghost-online from the ordering race. *(Report 2 #6)*
- **M3. Apply `WithErrorRecovery` to all handlers (enforce structurally).** *(Report 2 #7)*
- **M4. Route stderr through the logger; add log-level gating + correlation ids.** *(Report 2 #9, Report 3 #1/#3)*
- **M5. Add connection draining to graceful shutdown.** Smooths rolling deploys. *(Report 5)*

### Low
- **L1. Lock down CORS when credentials are enabled.** *(Report 2 #13)*
- **L2. Decide block-check fail-open vs fail-closed explicitly per policy.** *(Report 2 #11)*
- **L3. Cap event-dispatcher fan-out goroutines with a semaphore.** *(§G)*
- **L4. Document/guard the long-polling+sticky requirement (or keep WS-only enforced).** *(Report 2 #12)*

---

## Verdict

**The core architecture is sound and genuinely built for a high-concurrency, multi-instance messenger — but it is not yet production-ready as-is. It needs a focused hardening pass, not a redesign.**

The hard part is done right: cross-node delivery works through a properly-wired Redis adapter, all cross-instance state is externalized to Redis/Cassandra/gRPC, the connection lifecycle is leak-resistant with uniform cleanup, core concurrency is correct, and the layering is clean and extensible. No incorrectly-per-instance shared state was found, and the trust model is coherent *within its assumptions*.

What blocks production is a small set of **additive** gaps, not structural flaws:

- **Minimal path to production** (do these first): **C1** (enforce origin trust — otherwise a critical impersonation hole), **H1** (health/readiness/metrics — otherwise unoperable and un-autoscalable), **H2** (Kafka retry/DLQ — otherwise silent message loss), **H3** (ack-forgery authz). With these four, the service can run safely at scale behind APISIX.
- **Ideal path** (operational maturity): add **M1–M5** (drop/skip metrics, presence fencing, universal panic recovery, structured logging + correlation ids + tracing, connection draining) and the Low items, plus adapter/Redis HA and dashboards.

In short: **architecturally fit for purpose and scale-capable; conditionally production-ready once the Critical + High items land.** The design does not need to be rethought — it needs its observability, reliability, and trust-enforcement edges finished.

---

*Every claim above is grounded in the source at the cited `file:line`. Where behavior depends on deployment (origin enforcement, sticky sessions, Redis HA) rather than code, that is stated as such.*
