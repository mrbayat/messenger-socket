# Socket.IO WebSocket Server — Problems & Risks Audit

**Service:** `socket-gateway-service` (`new-apigateway-socket`)
**Focus:** what is *wrong or risky* in the current design — with a deep, code-grounded analysis of the **Socket.IO Redis adapter** at its center.
**Companion:** [`websocket-architecture.md`](./websocket-architecture.md) describes *how it works*; this document is the critical view.

> Every finding cites exact `file:line`. Library findings cite the adapter source in the module cache: `github.com/zishang520/socket.io-go-redis@v1.3.0` (referred to below as **lib:** `redis-adapter.go`). Where behavior depends on deployment rather than code, that is stated.

---

## 1. Executive summary

The core design is genuinely multi-instance capable — the Redis adapter **is** wired, and cross-node state lives in Redis/Cassandra/gRPC (this was verified and is *not* the problem). The problems are concentrated in **four themes**:

1. **The Redis adapter is the classic pub/sub adapter**, which is correct but has hard scaling and resilience edges: **O(N) broadcast amplification**, **silent drop of cross-node messages on Redis failure**, and **zero adapter observability** (no error handler, no metrics). It is also a **single-Redis SPOF shared with the app cache**, and the connect path publishes room joins cluster-wide even for local sockets.
2. **Observability is near-absent** — no `/health`/`/readyz`/`/metrics`, no metrics system, errors go to `os.Stderr`, and the adapter's failures are invisible.
3. **Reliability gaps cause silent data loss** — Kafka skip-on-error (no DLQ/retry), async drop-on-full, non-gating persistence.
4. **Trust & authorization gaps** — no proof-of-origin for the injected identity (impersonation if network isolation is not enforced), and a client-controlled ack fan-out target (receipt forgery).

### Risk dashboard

| # | Problem | Area | Severity |
|---|---------|------|----------|
| A-1 | Classic adapter: O(N) broadcast amplification (every node gets every broadcast) | Adapter / scaling | **High** |
| A-2 | Cross-node broadcasts silently dropped on Redis publish failure | Adapter / resilience | **High** |
| A-3 | Adapter Redis errors invisible (no error handler, no metrics, boot-only health) | Adapter / observability | **High** |
| A-7 | Single Redis = SPOF + bottleneck shared by adapter **and** app cache; no HA config | Adapter / infra | **High** |
| A-4 | Synchronous PUBLISH on the hot path with default 3s write timeout | Adapter / latency | **Medium** |
| A-5 | Room join/leave published cluster-wide even for local sockets (connect path) | Adapter / efficiency | **Medium** |
| A-6 | Adapter bound to the signal context → emits fail during graceful drain | Adapter / shutdown | **Low–Med** |
| S-1 | No proof-of-origin for gateway-injected identity | Security | **Critical** (if network not enforced) |
| O-1 | No health/readiness/metrics endpoints; no metrics system | Observability | **High** |
| R-1 | Kafka skip-on-error: no retry, no DLQ | Reliability | **High** |
| S-2 | Seen/Delivered-ack fan-out target is client-supplied & unverified | Security | **Med–High** |
| R-2 | Async drop-on-full is silent (no metric/log) | Reliability | **Medium** |
| C-1 | DeviceOnline-after-Offline ordering race | Concurrency | **Medium** |
| L-1 | `WithErrorRecovery` not applied to all handlers | Robustness | **Medium** |
| L-2 | No connection draining on shutdown | Shutdown | **Medium** |
| Others | ack authz, correlation IDs, block fail-open, CORS, unbounded fan-out, session-store polling caveat | mixed | Low–Med |

**Overall risk: MEDIUM-HIGH.** The architecture is sound and does **not** need a redesign, but it is **not production-ready for high concurrency at many instances** until the adapter resilience/observability edges and the Critical/High items are addressed.

---

## 2. Redis adapter analysis (primary focus)

### 2.0 What is actually wired

`internal/infrastructure/socketio/adapter/redis_adapter.go:39-72` builds a **go-redis v9** client, `PING`s it once, wraps it (`rediswrap.NewRedisClient(ctx, v9)`), and assembles a **`socketioredis.RedisAdapterBuilder`** with `DefaultRedisAdapterOptions()` keyed by `SOCKETIO_ADAPTER_CHANNEL_PREFIX`. This is attached in production (`wire_gen.go:199-208` → `server.go:58-60`). Cross-node delivery works.

**The chosen variant is the *classic* pub/sub adapter** — not the `sharded-adapter` (Redis 7 `SSUBSCRIBE`) nor the `streams-adapter` also shipped in the same library. That choice drives most of the findings below.

**Key mechanism (lib `redis-adapter.go:122-202`):** on construction, each node:
- `PSubscribe(channel+"*")` where `channel = "<prefix>#/#"` — i.e. subscribes to the pattern `socket.io#/#*` (all rooms of the `/` namespace) — `redis-adapter.go:157`;
- `Subscribe(requestChannel, responseChannel, specificResponseChannel)` for cross-node request/response — `:180`;
- runs two goroutines looping on `ReceiveMessage` — `:159-201`.

**Room/socket membership is kept IN-MEMORY per node** (`r.Rooms()`, `r.Adapter`, `hasRoom` at `:245-248`). **Redis is used only as a pub/sub transport — no room/socket keys are written to Redis.** This is important and corrects a common assumption (see §2.5).

---

### 2.1 Presence & correctness of the adapter — CORRECT (not the problem)

The adapter is initialized before connections are handled (Wire builds the server with the adapter constructor before `Install`), on every instance, pointing at the same Redis (same `RedisConfig`). Broadcasts and room ops route through it. **Cross-node delivery is correct.** This section is a deliberate "genuinely sound" note; the problems are in resilience/scaling/observability below.

---

### 2.2 Cross-node delivery semantics

**Fact:** joins/leaves and emits **do** propagate cross-node — but through a fan-out-to-all-nodes model, and joins publish even when the socket is local.

#### A-1 — O(N) broadcast amplification (classic pub/sub) — **High** (scaling)

- **Location:** lib `redis-adapter.go:157` (pattern subscribe `socket.io#/#*`), `:588-613` (`Broadcast` → `Publish`), `:205-243` (`onMessage` local filter).
- **Explanation:** every node pattern-subscribes to `socket.io#/#*`. A broadcast publishes to `socket.io#/#<room>#` when there is **exactly one** target room (`:600-605`), else to the generic `socket.io#/#` channel. **Either way, every node receives the message over the network** because the pattern `*` matches all room channels. The per-message room suffix only lets a non-member node **skip decoding** via `hasRoom` (`:217-220`) — it does **not** reduce network fan-out.
- **Root cause:** the classic adapter uses non-sharded Redis Pub/Sub; a single logical channel space is broadcast to all subscribers.
- **Impact:** Redis pub/sub egress and per-node receive/CPU scale as **O(nodes × total-message-rate)**, independent of how targeted each emit is. A message for one device on node A is still delivered over the wire to all N nodes. At high instance counts and message rates (a busy messenger), the single Redis's pub/sub throughput and every node's receive loop become the scaling ceiling. `EmitToRooms` (multi-room, e.g. typing fan-out) publishes to the **generic** namespace channel (`:600` requires exactly one room), so it is received *and decoded* by every node regardless of membership.
- **Fix:** for target scale, switch to the **sharded adapter** (`socketioredis` sharded builder — Redis ≥7 `SSUBSCRIBE`, per-room sharded channels that only reach interested nodes) or the **streams adapter**; benchmark against expected node-count × message-rate. Alternatively shard Redis by namespace/room. Whichever: measure pub/sub ops/sec headroom before it is the bottleneck.

#### A-5 — Room joins/leaves published cluster-wide even for local sockets — **Medium** (efficiency)

- **Location:** `internal/infrastructure/socketio/room/joiner.go:32-74` (`In(Room(socketID)).SocketsJoin(Room(roomName))`), lib `redis-adapter.go:783-817` (`AddSockets`/`DelSockets` publish REMOTE_JOIN/LEAVE unless the `Local` flag is set).
- **Explanation:** the `RoomJoiner` addresses sockets by **socket-id room** through the cluster-wide broadcast operator. The adapter's `AddSockets` publishes a `REMOTE_JOIN` request to the request channel (`:789-798`) **for every join** unless `opts.Flags.Local` is set — which the joiner never sets. Every node receives and processes the request (`:315-332`); only the node that owns the socket actually joins, the rest no-op. At connect the gateway joins **3 rooms** (`hello/hello.go:84-95`), so **3 Redis publishes per connection**, each processed by all N nodes — even though `hello.OnConnect` already holds the local `*socket.Socket`.
- **Root cause:** using the port's socket-id indirection (`SocketsJoin`) instead of the local `socket.Join(room)` on the socket object in hand.
- **Impact:** 3× connection-rate extra request-channel traffic + N-node processing per join; magnified during reconnect storms (e.g. after a deploy). Worse, it couples the **connect path to Redis availability**: a Redis blip delays/dropps room joins for freshly connected sockets, which would silently break their message delivery. Disconnect leaves have the same shape (`disconnect/handler.go:182-183`).
- **Fix:** in the connect/disconnect hooks, call `s.Join(room)` / `s.Leave(room)` directly on the local socket object (in-process, no Redis). Reserve the cluster-wide `SocketsJoin`/`SocketsLeave` for genuinely remote operations (moving a socket that lives on another node). This is a small, high-value change that removes Redis from the hot connect path.

#### Targeted emits are handled correctly (no "assume-local" bug)

`Emitter.EmitToSocket` addresses the socket's id-room and emits through the adapter (`emitter.go:35-43`) — it does **not** assume the socket is local. This common bug is **absent**: a message for a socket on another node is published and the owning node delivers it. (It still incurs A-1 fan-out.)

---

### 2.3 Redis connection & resilience

#### A-2 — Cross-node broadcasts silently drop on Redis publish failure — **High** (resilience)

- **Location:** lib `redis-adapter.go:607-609` (`Broadcast`: `Publish(...).Err()` → `r.redisClient.Emit("error", err)` → **continues**), `:472-481` / `:706-708` / `:795-797` (same pattern for responses/requests). Local delivery still runs via `r.Adapter.Broadcast(packet, opts)` at `:612`.
- **Explanation:** a broadcast publishes to Redis and, on error, emits an `"error"` event **to an EventEmitter that has no application listener** (see A-3) and proceeds. The message is **not** retried, buffered, or surfaced. Same-node recipients still receive it (local broadcast), which *masks* the failure from the sender's perspective.
- **Root cause:** Pub/Sub is fire-and-forget at-most-once; the adapter does not (and structurally cannot) guarantee delivery, and the app registers no failure handling.
- **Impact:** during a Redis outage or failover window, **every user connected to a different node than the sender silently misses messages** — typing, presence, and message frames — with no error, no metric, no reconnect-time recovery for ephemeral events. Durable direct messages are partially mitigated because the app persists `device_events` to Cassandra and replays on reconnect (`eventdispatcher`), but **ephemeral events (typing, presence, call signaling) are lost outright**, and even durable events are delayed until the recipient reconnects.
- **Fix:** (1) register an app error handler (A-3) and **alert** on adapter publish errors; (2) ensure Redis HA so the failure window is short (A-7); (3) for delivery-critical ephemeral events, accept the loss explicitly or move them onto the durable path; (4) treat a sustained adapter-publish error rate as a readiness failure so the LB stops sending new connections to a node that cannot fan out.

#### A-3 — Adapter Redis errors are invisible — **High** (observability)

- **Location:** the app never registers `.On("error", ...)` on the adapter's `RedisClient` (`redis_adapter.go:57` constructs it and stops there). The library's only listener is `friendlyErrorHandler`, which merely logs a one-time warning that the handler is missing (lib `redis-adapter.go:149-156`). All publish/subscribe/receive/unsubscribe errors are `Emit("error", …)`-ed into that emitter and effectively dropped (the library's own `redis_log` writes at Debug/Warning to its logger, **not** `pkg/logger`, and no metric is produced).
- **Root cause:** missing error subscription + no metrics facade.
- **Impact:** operators have **no visibility** into adapter health. A pub/sub connection that is up for `PING` (A-0 boot check) but silently not receiving (e.g. after a failover that dropped the pattern subscription) is undetectable. Combined with A-2, cross-node delivery can be broken with **zero signal**.
- **Fix:** register `adapterRedisClient.On("error", func(a ...any){ logger.Error("socketio adapter redis error", "err", a) ; metrics.Inc(...) })` at wiring time; export counters for publish errors and receive errors; add a **runtime** adapter health probe that verifies pub/sub round-trips (publish a heartbeat to a control channel and confirm receipt), not just `PING` (`redis_adapter.go:75-80`, which is boot-only via `app.go:112-132`).

#### Connection setup, reconnection, pooling, timeouts

- **Pub/sub connections:** go-redis uses **dedicated connections** for `PSubscribe`/`Subscribe` (separate from the command pool), and **auto-reconnects/re-subscribes** on transport error; the adapter's receive loops `continue` on error and only exit on `redis.ErrClosed` (lib `redis-adapter.go:167-174,190-197`). So transient blips recover — **but messages published during the outage are lost** (no replay). This is acceptable *if* observed and short; today it is neither (A-2/A-3).
- **A-4 — Synchronous PUBLISH with default timeouts on the hot path — Medium (latency).** The v9 client sets only `Addr/Password/DB/PoolSize/MinIdleConns` (`redis_adapter.go:44-50`); `RedisConfig` has **no timeout fields** (`config/redis_config.go:5-10`), so go-redis defaults apply (Dial 5s, **Read 3s, Write 3s**). `Emitter.EmitTo*` calls `adapter.Broadcast` → `Publish(...).Err()` **synchronously in the caller's goroutine** (`emitter.go:35-111`, lib `:607`). A slow/hung Redis therefore blocks the emitting goroutine up to ~3s — and inbound Kafka handlers emit inline in the **synchronous** Strategy-A consume loop (`kafka/runner.go:145-186`), so a Redis stall becomes Kafka head-of-line blocking. **Fix:** add explicit tight `DialTimeout`/`ReadTimeout`/`WriteTimeout` to `RedisConfig` and both clients; consider a bounded emit worker so Redis latency never stalls the consume loop; monitor publish latency.
- **Failover / topology:** the client is a **single-node** `redis.NewClient` (not `NewFailoverClient`/`NewClusterClient`) — see A-7. On a Sentinel/Cluster topology change, a single-node client does not follow the new primary; it depends on the address being a stable proxy/VIP. Whether that VIP exists is a deployment fact **not determinable from the code**.

---

### 2.4 Scaling characteristics

- **A-1 (above)** is the dominant scaling limit: every broadcast reaches every node.
- **Redis bookkeeping / key growth:** **none** — the classic adapter stores no room/socket state in Redis (membership is in-memory per node). So there is **no key growth and no TTL/cleanup concern** for room membership in Redis. The only Redis interactions are `PUBLISH`, pattern/channel `SUBSCRIBE`, and `PubSubNumSub` for `ServerCount` (lib `:905-916`). This is a genuine strength of the classic adapter and removes an entire class of "stale key" problems.
- **A-7 — Single Redis SPOF + shared bottleneck — High (infra).** `RedisConfig` exposes no Sentinel/Cluster fields (`config/redis_config.go`); the adapter (v9) and the **application cache** (v7, `cache/redis/client.go:25-30`) point at the **same single Redis**. Impact: (1) Redis down = cross-node delivery stops (silently, A-2) **and** presence/acks/device-sequences/rate-limit-L2/call-state all fail at once — a correlated, whole-system failure; (2) the adapter's O(N) pub/sub load competes with app cache traffic on one instance. **Fix:** run Redis in HA (Sentinel or Cluster) and use `redis.NewUniversalClient`/`NewFailoverClient`; strongly consider a **separate Redis (or DB)** for the adapter vs. the cache so pub/sub load and cache load do not contend; capacity-plan pub/sub ops/sec.
- **Pool sizing:** `PUBLISH`/`PubSubNumSub` use the command pool (`PoolSize` from the shared `RedisConfig`). At high broadcast rates from many goroutines, an undersized pool blocks emitters (compounding A-4). Size `REDIS_POOL_SIZE` for peak emit concurrency and monitor pool waits.

---

### 2.5 Consistency & edge cases

- **Stale room membership after a node crash — NOT an issue (by design).** Because membership is in-memory per node (§2.0), a crashed node leaves **no** stale Redis keys and **no** stale membership on surviving nodes (they never held it). Broadcasts to a crashed node's sockets simply don't reach them (correct — those sockets are gone). The real risk is not stale state, it is **A-2 (silent drop)** and **A-1 (amplification)**.
- **A-6 — Adapter bound to the process signal context → emits fail during graceful drain — Low–Medium.** `adapter.New(ctx, …)` receives the **signal context** (`main.go:39-45` → `wire_gen.go:168,199`) and uses it for **all** Redis ops, including `Publish` (lib `:607`) and `Close`'s `PUnsubscribe` (`:918-928`). On SIGTERM the context cancels *at the start* of shutdown, so any emits during the drain window (final Kafka handlers, disconnect-triggered fan-out) fail with `context.Canceled` (swallowed). **Fix:** give the adapter its own context cancelled only *after* the socket/Kafka drain completes, or drain before signaling shutdown.
- **Ordering:** the adapter provides **no cross-node ordering guarantee**. Redis Pub/Sub preserves order per channel per publisher, but two nodes publishing to the same room interleave arbitrarily. The app does not rely on transport order — it uses monotonic `device_seq` (Redis `INCR`) + client-side reordering, with Kafka partition-key ordering upstream. So message ordering is an **app-layer** guarantee, not the adapter's. **Caveat:** ephemeral events without sequence numbers (typing, presence) can arrive out of order; usually harmless.
- **Duplicate delivery:** the adapter itself is at-most-once (no dupes). Duplicates originate upstream from **Kafka at-least-once** redelivery; the app dedups via `device_seq` and ack idempotency (`HSETNX`, `messageacktracker`). So dupes are an app concern, handled — but note the coupling: adapter delivery + Kafka redelivery + app dedup must all stay consistent.
- **Namespaces:** only `/` is used; one adapter instance, one pubsub pair. If multiple namespaces were introduced, each would create its own PSubscribe/Subscribe pair per node (lib `:144-147` builds per-namespace channels) — multiplying subscriptions. Not an issue today; a scaling factor to remember before adding namespaces.
- **`ServerCount` / request maps:** `ServerCount` does a `PubSubNumSub` round-trip per remote fetch/allRooms/serverSideEmit (lib `:905-916`); pending `requests`/`ackRequests` self-clean via `requestsTimeout` (default 5s, `:127-131`) or completion. The gateway's hot path uses only fire-and-forget `Broadcast`, so these are low-impact today.

---

### 2.6 Configuration & operations

- **Env-driven:** channel prefix is env-driven (`SOCKETIO_ADAPTER_CHANNEL_PREFIX`, required non-empty — `socketio_config.go:21,56`); Redis address/pool from `RedisConfig`. No hardcoded adapter values. **Same Redis across instances** is required and is the case (single address). ✅
- **Shared prefix default `socket.io`:** if two independent socket.io clusters ever shared one Redis with the default prefix, they would cross-talk on the same pub/sub channels. Give each deployment a distinct prefix. Low risk, worth noting.
- **Observability into adapter health:** effectively **none** at runtime (A-3). Only a **boot-time** `PING` (`redis_adapter.go:75-80`, `app.go:118`). No pub/sub metrics, no dropped-broadcast counter, no Redis-error surface.

### Redis-adapter recommendations (summary)

| Finding | Fix |
|---|---|
| A-1 amplification | Adopt the **sharded** (or streams) adapter at scale; benchmark node-count × msg-rate |
| A-2 silent drop | Register error handler + **alert**; Redis HA; readiness-fail on sustained publish errors; keep durable events on the Cassandra/replay path |
| A-3 invisible errors | `.On("error")` → `pkg/logger` + metrics; **runtime** pub/sub round-trip health probe |
| A-4 sync publish, no timeouts | Add `Dial/Read/Write` timeouts to `RedisConfig`; bounded emit worker off the Kafka consume loop |
| A-5 cluster-wide local joins | Use local `s.Join/Leave` on the connect/disconnect path |
| A-6 signal-context coupling | Separate adapter lifecycle context; drain before cancel |
| A-7 single Redis SPOF | HA (Sentinel/Cluster) via UniversalClient; separate adapter Redis from cache Redis |

---

## 3. Other problems (grouped)

### 3.1 Observability

**O-1 — No health/readiness/metrics endpoints; no metrics system — High.**
- **Location:** only the Socket.IO path is mounted (`server.go:64-65`); `Mux()` is exposed but unused (`server.go:87`); `healthCheckAll` is boot-only (`app.go:112-132`); no Prometheus/OTel in `go.mod`; rate-limit `AtomicMetrics.Snapshot()` is never exposed.
- **Impact:** Kubernetes cannot poll liveness/readiness; there is **no aggregate runtime visibility** (connection count, event/error rate, async queue depth/drops, adapter publish errors). Incident response is limited to grepping stdout.
- **Fix:** add `/healthz` + `/readyz` (reuse dependency checks) + `/metrics` on the existing mux; add a metrics facade with the counters above.

**O-2 — Errors bypass the structured logger; no correlation IDs; Debug always prints — Medium.**
- **Location:** async pool, Kafka runner, IDENTIFY, recovery wrapper write to `os.Stderr` (`async/runner.go:116`, `kafka/runner.go:198-208`, `identify.go:414`, `recovery.go:84-111`); handlers use `context.Background()` everywhere (no trace id); `logger.Debug` always prints (`logger/logger.go:61`).
- **Fix:** route all errors through `pkg/logger`; thread a correlation id from handshake → context → logs/gRPC; add log-level gating.

### 3.2 Reliability / integration

**R-1 — Kafka skip-on-error: no retry, no DLQ — High.**
- **Location:** `kafka/runner.go:172-183` marks the offset **unconditionally** (even on handler error/panic), auto-commit ~1s; `safeHandle` logs to stderr (`:194-211`).
- **Impact:** any message whose handler errors is **silently lost** (offset advances) — presence, device-events, notifications. At-least-once only across crashes.
- **Fix:** bounded retry + DLQ topic; commit only on success or after DLQ-park.

**R-2 — Async drop-on-full is silent — Medium.**
- **Location:** `async/runner.go:75-84` non-blocking send, drops on full, no metric/log.
- **Impact:** under load, `DeviceOffline`/`DeviceHeartbeat`/`Checkpoint` silently discarded → ghost-online presence, un-checkpointed sequences.
- **Fix:** counter + sampled log on drop; alert; size the pool from measured load.

**R-3 — Non-gating persistence to Cassandra — Medium (documented trade-off).**
- **Location:** `eventdispatcher/dispatcher.go:417-439` — emit no longer waits on persist.
- **Impact:** a crash between emit and persist drops the event from the durable replay log.
- **Fix:** make gating configurable for must-not-lose events.

### 3.3 Concurrency / lifecycle

**C-1 — DeviceOnline-after-Offline ordering race — Medium.**
- **Location:** `DeviceOnline` (`identify.go:450`), `DeviceOffline` (`disconnect/handler.go:203`), `DeviceHeartbeat` all submitted to the **unordered** async pool (`async/runner.go:75-96`).
- **Impact:** a connect-then-immediately-disconnect can land `DeviceOnline` after `DeviceOffline` → device stuck "online" until the presence service times it out (and the online-devices SET TTL expires).
- **Fix:** attach a monotonic per-device sequence / connect epoch so the presence service ignores stale transitions.

**L-1 — `WithErrorRecovery` not universal — Medium.**
- **Location:** `recovery.go:65-71` (TODO); `chatjoin`, `chatleave`, `chattypingstart`, `chattypingend`, `userpresenceupdate`, and `heartbeat` are unwrapped.
- **Impact:** a panic in those handlers is caught only by library-level recovery (if any) — risk of dropped events / instability.
- **Fix:** wrap all handlers; enforce structurally inside `Install`.

**L-2 — No connection draining on shutdown — Medium.**
- **Location:** `server.go:115-129` (`io.Close(nil)` + `http.Shutdown`); `main.go:64-77` (30s bound). In-flight event handlers are not awaited; clients are cut, not drained.
- **Impact:** abrupt disconnect of all sockets on every deploy → reconnect thundering-herd (softened by client backoff+jitter, but no server-side deregister/drain window).
- **Fix:** on SIGTERM, deregister from the LB, stop accepting upgrades, emit a shutdown hint, drain, then close.

**L-3 — Unbounded fan-out goroutines in the dispatcher — Low.**
- **Location:** `eventdispatcher/dispatcher.go:301-366,417-439` — one goroutine per device per event, no cap; bounded in practice by the synchronous Kafka loop.
- **Fix:** a semaphore before scale.

### 3.4 Multi-instance state

**M-1 — In-memory session store — Low (given WebSocket-only).**
- **Location:** `socketsession/store.go:50-75` — per-instance map keyed by socket id.
- **Impact:** fine for WebSocket (a socket is pinned to one instance). Breaks only under **HTTP long-polling without sticky sessions** → `Get` misses on a non-owning node → defensive disconnect (`identify.go:291-295`). Mitigated by `SOCKETIO_TRANSPORT_WEBSOCKET_ONLY=true` (`.env.example:41`).
- **Fix:** keep WS-only enforced, or back the store with Redis (the interface already anticipates it) if polling is ever enabled.

### 3.5 Security

**S-1 — No proof-of-origin for the injected identity — Critical (if network isolation not enforced).**
- **Location:** `hello/hello.go`, `socketsession/data.go:112-157` — identity is trusted from `X-*` headers; no mTLS/shared-secret/signature verifies the request came from APISIX.
- **Impact:** if a client can reach the gateway directly, it sets `X-User-Id`/`X-User-Role` itself and **impersonates any user**. Nothing in code prevents this.
- **Fix:** enforce mTLS or a signed header from APISIX, verified before `BuildSessionFromHeaders`. Fail closed.

**S-2 — Seen/Delivered-ack receipt forgery — Medium–High.**
- **Location:** `directmessageseen/dispatcher.go:73-118` resolves fan-out devices from the **client-supplied** `payload.SenderID` via `GetOtherUserDeviceIDs(in.SenderID, …)`; delivered-ack is analogous. No check that `SenderID` ever messaged this user in `payload.ChatID`.
- **Impact:** a client can inject fabricated "seen/delivered" receipts into any user's device rooms (bounded by rate limits).
- **Fix:** derive the target from server state (the message's real sender for `chatId`), or verify the relationship before fan-out.

**S-3 — Validators are structural only (no authorization) — Medium.**
- **Location:** e.g. `directmessagevalidator/validator.go:98-165` — required-field/enum/cap checks, no chat-membership check. DM send is partly guarded by a block check that **fails open** (`directmessagesend/handler.go:229-232`); ack/notification paths are not.
- **Fix:** add membership/relationship authorization on send + ack paths.

**S-4 — CORS may be `*` with credentials — Low.** `server.go:136-147`. Lock to an explicit allow-list when credentials are enabled.

---

## 4. Anti-patterns

1. **`os.Stderr` as an error sink.** Adapter (via missing handler), async pool, Kafka runner, IDENTIFY, and recovery all bypass the structured logger — the most incident-relevant events are the least observable.
2. **Silent failure as the default policy.** Adapter publish drop (A-2), async drop-on-full (R-2), Kafka skip-on-error (R-1), block fail-open — each is a *reasonable resilience choice made invisible*. Silent + unmetered = anti-pattern.
3. **Redis on the hot connect path unnecessarily.** Cluster-wide `SocketsJoin` for local sockets (A-5) turns an in-process operation into a network round-trip processed by every node.
4. **Trusting client-supplied routing keys.** `SenderID`/`ChatID` from the payload drive ack fan-out without authorization (S-2/S-3).
5. **Boot-only health as "health."** `healthCheckAll` runs once at startup; there is no runtime health, so degradation (adapter pub/sub down, Redis slow) is undetectable.
6. **Partially-applied cross-cutting decorator.** `WithErrorRecovery` on most-but-not-all handlers is easy to forget for the next one.

---

## 5. Prioritized remediation list

### Critical
- **S-1** Enforce APISIX→gateway origin (mTLS or signed header), verified before building the session. *Without it, full user impersonation is possible if the service is reachable directly.*

### High
- **A-2 + A-3** Register an adapter Redis **error handler** (→ `pkg/logger` + metrics), **alert** on publish/receive errors, and add a **runtime** pub/sub round-trip health probe; readiness-fail on sustained adapter errors. *Makes cross-node delivery failures visible and actionable.*
- **A-7** Run Redis in **HA** (Sentinel/Cluster via UniversalClient) and **separate the adapter Redis from the cache Redis**. *Removes the correlated SPOF and pub/sub-vs-cache contention.*
- **A-1** Plan the move to the **sharded/streams adapter** for target scale; benchmark now. *Removes the O(N) broadcast ceiling.*
- **O-1** Add `/healthz` + `/readyz` + `/metrics` and a metrics facade. *Prerequisite for operating and autoscaling.*
- **R-1** Kafka **retry + DLQ**; commit only on success/park. *Stops silent inbound-message loss.*
- **S-2** Authorize (or server-derive) seen/delivered-ack fan-out targets. *Closes receipt forgery.*

### Medium
- **A-4** Add explicit Redis `Dial/Read/Write` timeouts; move emits off the synchronous Kafka consume loop (bounded worker). *Stops Redis latency from stalling event/Kafka processing.*
- **A-5** Use local `s.Join/Leave` on the connect/disconnect path. *Removes 3× per-connection Redis publishes and decouples connect from Redis.*
- **R-2** Metric + log async drop-on-full; size the pool from load.
- **C-1** Per-device sequence/fence on presence transitions.
- **L-1** Apply `WithErrorRecovery` to all handlers (enforce in `Install`).
- **L-2** Connection draining on shutdown (LB deregister + drain window).
- **O-2** Route errors through the logger; add correlation IDs + log-level gating.
- **S-3** Membership/authorization checks on send + ack paths.

### Low
- **A-6** Separate adapter lifecycle context (don't reuse the signal context for publishes).
- **L-3** Semaphore-cap dispatcher fan-out goroutines.
- **M-1** Keep WS-only enforced (or Redis-back the session store if polling is enabled).
- **S-4** Lock down CORS when credentials are enabled.
- **R-3** Make Cassandra persistence gating configurable for must-not-lose events.
- Distinct adapter channel prefix per deployment.

---

## 6. Verdict

**The Socket.IO server is architecturally fit for a multi-instance messenger and does not need a redesign — but it is not yet production-ready at high concurrency across many instances.** The Redis adapter is correctly wired and cross-node delivery works; the problems are **resilience, observability, scaling headroom, and a few trust/authorization gaps**, all fixable additively.

- **Minimal path to production (must-do):** **S-1** (enforce origin trust), **A-2/A-3** (adapter error visibility + alerting), **A-7** (Redis HA + separate adapter Redis), **O-1** (health/metrics endpoints), **R-1** (Kafka DLQ/retry), **S-2** (ack authz). With these, the server can operate safely behind APISIX at moderate scale. **A-4** and **A-5** should ride along because they are small and remove real hot-path Redis risk.

- **Ideal path (high scale + operational maturity):** move to the **sharded/streams adapter** (**A-1**) with capacity-planned, HA, dedicated adapter Redis; full metrics + tracing + correlation IDs (**O-1/O-2**); presence fencing (**C-1**); universal panic recovery (**L-1**); connection draining (**L-2**); and the remaining Medium/Low items.

**Bottom line:** the design is sound; the **adapter's silent-failure + zero-observability posture** and the **single shared Redis** are the sharpest risks for multi-instance operation, and the **classic pub/sub amplification** is the ceiling for *high* scale. Fix the Critical + High list and the server is production-capable; complete the Ideal path for true high-concurrency, many-instance operation.

---

*All findings are grounded in the cited source, including the adapter library at `github.com/zishang520/socket.io-go-redis@v1.3.0`. Deployment-dependent items (origin enforcement, Redis HA/VIP, sticky sessions) are called out as such rather than assumed.*
