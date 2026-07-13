# Directed Routing — Design (Phases 1–4)

**Component:** cross-node real-time message delivery via a distributed **Connection Registry** and **directed node-to-node routing**, replacing the Socket.IO Redis adapter.
**Status:** DESIGN ONLY. Phases 1–4 below. **No implementation code** — Phase 5 begins only after explicit approval.
**Language/Stack:** Go, Clean/Onion Architecture; DragonflyDB (Redis-compatible) for the registry and node-inbox transport; Socket.IO retained **only** as the edge WebSocket transport (in-memory adapter, local-only — no cross-node routing).

> Grounding: this design is idiomatic to the existing repo. The `Cache` port already exposes `Eval` (Lua), pipelined batch ops (`IncrBatch`, `SAddWithExpireBatch`, `ExpireBatch`, `SMembersBatch`), `HGetAll`, `SAdd/SRem`, `Incr`, `SetNX` (`internal/application/port/cache_port.go`), and the codebase already runs atomic Lua over Dragonfly (`messageacktracker`). A dedicated **TransportAdapter** port is added for per-node pub/sub (the `Cache` port has no pub/sub, by design).

---

## Phase 1 — Architecture Document

### 1.1 Scope, delivery guarantee, terminology

**In scope:** real-time delivery of a message to sockets that are *currently connected*, routed **only** to the nodes that own destination sockets; the distributed **Connection Registry** that makes that possible; its lifecycle, fencing, failure recovery, and observability.

**Delivery guarantee of this component (stated plainly):**
> **Best-effort, at-most-once, real-time delivery to online sockets.** If a target socket is gone (disconnected, node crashed, inbox saturated, registry unreachable) between resolution and delivery, this component does **not** retry indefinitely or guarantee delivery — it **reports the miss** to a hand-off port (`MissReporter`) so the separate, out-of-scope durable path can act. Silent drop on a race is a defect; every non-delivery is either delivered locally or reported.

**Out of scope (integration points only — contracts defined, not implemented):** durable message storage / history; offline delivery / store-and-forward / push; connection auth/authz; and the reserved LastSeen / Online-Status feature. The word "Presence" is **not** used anywhere; the stored unit is a **Connection**.

**Terminology:** the shared store is the **Connection Registry**. Its unit is a **Connection** = (userId, deviceId, socketId, nodeId, connectionEpoch, connectedAt, lastHeartbeatAt, metadata).

### 1.2 Design principles

1. **No broadcast, ever.** Delivery cost is **O(destination_nodes)** — never O(total_nodes). Each node subscribes only to its own inbox; publishers publish only to destination node inboxes.
2. **The node owns its truth.** Each node holds an authoritative in-memory table of *its* local connections; the Dragonfly registry is the shared, soft-state *index* derived from those tables. This makes recovery trivial: a node re-asserts its own entries after any registry/transport disruption.
3. **Fencing over locking.** Correctness under reconnect/disconnect races comes from a **monotonic connectionEpoch** and atomic compare-before-write / compare-before-delete in Lua — never read-then-write in Go.
4. **Report, don't drop.** Every unroutable/undeliverable message is reported to `MissReporter`.

### 1.3 Component diagram

```mermaid
flowchart TB
    subgraph edge[Edge - per node, Socket.IO in-memory adapter local only]
      WS[Socket.IO server]
      CONN[Connect/Disconnect handlers - delivery ring]
      LSD[LocalSocketDispatcher - emit to local socketId]
    end

    subgraph app[Application ring - ports + use cases]
      RC[RegisterConnection UC]
      DC[DeregisterConnection UC]
      DM[DeliverMessage UC - routing orchestration]
      DI[DispatchInbound UC - dedup + local emit + miss]
      RE[ReapDeadNodes UC]
      LV[Liveness UC - node lease + conn TTL]
    end

    subgraph infra[Infrastructure ring - adapters]
      REG[(ConnectionRegistry - Dragonfly Lua)]
      RESV[ConnectionResolver + local cache TTL]
      PUB[RoutingPublisher]
      TRN[TransportAdapter - Dragonfly pub/sub per-node inbox]
      HB[HeartbeatManager - lease + batched TTL]
      MET[Metrics / Tracer / Logger]
    end

    MISS[[MissReporter port -> durable path OUT OF SCOPE]]
    KAFKA[[Inbound app events - Kafka handlers call DeliverMessage]]

    CONN --> RC --> REG
    CONN --> DC --> REG
    KAFKA --> DM
    DM --> RESV --> REG
    DM --> PUB --> TRN
    TRN -->|inbox: destination node only| DI
    DI --> LSD --> WS
    DI --> MISS
    DM --> MISS
    LV --> HB --> REG
    RE --> REG
    RC -. invalidate .-> RESV
    DC -. invalidate .-> RESV
    HB --> MET
    DM --> MET
```

### 1.4 Dependency graph (inward only)

```mermaid
flowchart LR
    D[domain/routing - pure Go] 
    A[application/routing - ports + use cases]
    I[infrastructure/routing - Dragonfly, pubsub, cache, socketio]
    P[delivery - socketio handlers, inbox runner]
    I --> A
    P --> A
    P --> I
    A --> D
    I --> D
    classDef pure fill:#eef,stroke:#88a
    class D pure
```

Rule enforced: **Socket.IO / Dragonfly / Kafka / gRPC types never appear in `domain` or `application` signatures.** Ports use only domain types and Go stdlib.

### 1.5 Transport decision (explicit, with rejected alternatives)

**Decision: DragonflyDB pub/sub, one channel *set* per node (`inbox:{nodeId}:{shard}`), for the real-time data plane.**

| Option | Latency | Delivery | Node join/leave cost | Verdict |
|--------|---------|----------|----------------------|---------|
| **Dragonfly pub/sub, per-node channel (chosen)** | Lowest (single hop, in-memory) | Ephemeral, at-most-once | None — a node just (un)subscribes its own channel | **Chosen.** Matches the at-most-once guarantee; O(destination_nodes) publish; no rebalance; trivial elasticity |
| Kafka partition per node | Higher (broker hop, batching) | Durable, ordered | High — partition-count ceiling; **rebalances on every node join/leave** (reconnect storms → rebalance storms → latency spikes); topic reconfiguration to add nodes | **Rejected for the data plane.** Durability/ordering are not this component's job; the durable/offline path (out of scope) can use Kafka |
| Socket.IO Redis adapter (status quo) | — | — | — | **Rejected — the problem being removed** (O(total_nodes) amplification) |
| Direct node→node gRPC/TCP mesh | Low | At-most-once | Needs a membership/addressing layer + N² connections | **Rejected for now.** Viable future optimization; the registry already provides addressing, but Dragonfly pub/sub gives us decoupling and backpressure isolation for free. Noted as an alternative if Dragonfly pub/sub fan-in becomes the bottleneck |

**Why at-most-once is the right guarantee here:** this layer delivers to *currently online* sockets. Anything requiring durability (offline user, crashed node) is, by definition, a job for the durable path — and we hand every such case to `MissReporter`. Adding Kafka-grade durability to the hot path would buy ordering/replay we don't need while importing rebalance latency exactly when we can least afford it (reconnect storms).

**Inbox hot-spotting & sharding:** a popular node's inbox is written to by all other nodes. We **shard each node's inbox into K sub-channels** `inbox:{nodeId}:{0..K-1}`. The node subscribes to all K (one consumer goroutine + bounded worker per shard). Publishers pick `shard = fnv(socketId) % K`. This (a) parallelizes a hot inbox across K consumers, and (b) preserves **per-socket FIFO** (a given socket's messages always land on the same shard, consumed in order). K is configurable (default 4–8).

**Backpressure policy (explicit):** each shard has a **bounded** in-process queue (default 8–16k). The Dragonfly subscriber never blocks (blocking would stall *all* sockets on the node). On queue-full: **drop the message, increment `node_inbox_dropped_total`, and report a miss (`InboxOverflow`)** to the durable path. Sustained overflow flips readiness to *degraded* so the LB stops sending new connections to the node. The `node_inbox_queue_length` metric maps directly to this decision (buffer → shed+report → degrade).

### 1.6 CAP stance (registry is soft state; AP-leaning)

Under a Dragonfly partition/outage, **real-time delivery degrades gracefully; the socket transport stays up; misses are reported.** Precise degraded behavior:

| Failure | Behavior | Miss reported? |
|---------|----------|----------------|
| Register fails (connect during outage) | Socket stays connected locally; it is invisible to routing until re-registered; the node retries registration in the background (its in-memory table is the source of truth) | Inbound to it → `NoConnection`/`RegistryUnavailable` |
| Resolve fails (cache miss + registry down) | Cached entries still route; genuine misses reported; never block the caller | `RegistryUnavailable` |
| Publish fails (Dragonfly down) | No local retry storm; report | `PublishFailed` |
| Node lease renewal fails | Node looks dead → its connections get reaped by peers → messages to them reported; on recovery the node re-registers all local connections and re-subscribes its inbox | `SocketGone` at other nodes |

**Never block the Socket.IO event loop on Dragonfly.** All registry writes on the hot connect/disconnect path are submitted through the existing bounded async pool with per-op timeouts.

### 1.7 Sequence diagrams

**Connect → register (fenced):**

```mermaid
sequenceDiagram
    participant C as Client
    participant N as Node (connect handler)
    participant LT as Node local table (in-mem)
    participant R as Dragonfly registry (Lua)
    C->>N: WS connect (identity already established upstream)
    N->>R: EVALSHA alloc_epoch(user,device) -> epoch (INCR, monotonic)
    N->>LT: store {device,socket,epoch} (authoritative local)
    N->>R: EVALSHA register(user,node,device,record,epoch,ttl) -> won?
    alt won (epoch >= stored)
        R-->>N: 1  (HSET user hash, HEXPIRE, SADD node set)
        N-->>C: ready
    else stale (a newer epoch already stored)
        R-->>N: 0  (no write) ; N closes/ignores the older socket
    end
```

**Message delivery (directed, O(destination_nodes)):**

```mermaid
sequenceDiagram
    participant UC as DeliverMessage UC (origin node)
    participant RV as Resolver (+local cache)
    participant R as Dragonfly registry
    participant T as TransportAdapter
    participant DN as Destination node inbox
    participant D as DispatchInbound (dest)
    participant S as Local socket
    UC->>RV: resolve(recipient userIds/deviceIds)
    RV->>RV: local cache lookup (TTL)
    alt cache miss
        RV->>R: HGETALL reg:user:{u} (per user)
        R-->>RV: connections [{node,socket,epoch}]
        RV->>RV: cache-fill (TTL)
    end
    UC->>UC: build routing table nodeId -> [(socket,shard)]
    loop per destination node (NOT all nodes)
        UC->>T: publish inbox:{node}:{shard}, {msgId,socket,payload}
        T->>DN: (single hop)
    end
    UC->>UC: recipients with zero connections -> ReportMiss(NoConnection)
    DN->>D: message
    D->>D: dedup by msgId (bounded TTL set)
    alt socket present locally
        D->>S: emit
    else socket gone
        D->>D: ReportMiss(SocketGone)
    end
```

**Reconnect race (different node) — no clobber:**

```mermaid
sequenceDiagram
    participant A as Node A (old)
    participant B as Node B (new)
    participant R as Dragonfly registry
    Note over A,B: device D connected on A (socket S1, epoch 5)
    B->>R: alloc_epoch(D) -> 6 ; register(D, S2, node B, epoch 6)
    R-->>B: 1 (6 >= 5, overwrites hash field -> now points to B/S2/6)
    Note over A: A finally observes S1 disconnect (delayed)
    A->>R: deregister(D, epoch 5, socket S1)
    R->>R: stored.epoch(6) != 5 -> DO NOT delete hash field (fenced)
    R->>R: SREM reg:node:A member(...|5|...) (only A's own member)
    R-->>A: ok (entry for B/S2/6 preserved)
```

**Node crash → reap (bounded, automatic):**

```mermaid
sequenceDiagram
    participant X as Crashed node X (lease expires)
    participant P as Peer node (reaper, lock holder)
    participant R as Dragonfly registry
    loop every ReapScan
        P->>R: SMEMBERS node:registry ; check each node:lease
        R-->>P: lease:X missing
        P->>R: SET reap:lock:X NX EX  (win the reap)
        P->>R: SMEMBERS reg:node:X  -> [user|device|epoch|conn ...]
        loop batched, pipelined
            P->>R: EVALSHA reap(user, device, epoch)  (guarded: only if stored.epoch <= deadEpoch)
        end
        P->>R: DEL reg:node:X ; SREM node:registry X
    end
    Note over R: X's connections invisible to routing within LeaseTTL + ReapScan
```

---

## Phase 2 — Domain Design

`internal/domain/routing` — **pure Go, zero external imports.**

### 2.1 Value objects & entities

- **Identifiers (typed VOs, not bare strings):** `UserID`, `DeviceID`, `SocketID`, `NodeID`, `ConnectionID`. Each validates non-empty on construction; `ConnectionID` is derived deterministically as `DeviceID + ":" + Epoch` (unique per connection attempt).
- **`ConnectionEpoch` (VO):** a `uint64` fencing token with the invariant *strictly increasing per (UserID, DeviceID)*. Exposes `GreaterOrEqual(other) bool` (the compare rule used by fencing) and `IsZero()`. Allocation is monotonic and atomic (Phase 3) — the VO only carries and compares the value; it never generates it.
- **`Connection` (entity/aggregate root):** `{UserID, DeviceID, SocketID, NodeID, Epoch, ConnectedAt, LastHeartbeatAt, Metadata map[string]string}`. Invariants: all ids non-empty; `Epoch > 0`; `LastHeartbeatAt >= ConnectedAt`. `ID() ConnectionID`. This is the record the registry stores/returns.
- **`RoutingTarget` (VO):** `{NodeID, SocketID, ConnectionID, Shard int}` — one destination socket, resolved.
- **`RoutingTable` (VO):** `map[NodeID][]RoutingTarget` built from resolution; guarantees **no duplicate SocketID** and groups by node for O(destination_nodes) publishing. Method `Nodes() []NodeID`, `TargetsFor(NodeID)`.
- **`OutboundMessage` (VO):** `{MessageID, Payload []byte, Recipients []Recipient, CreatedAt, TraceID}` where `Recipient = {UserID, optional DeviceID}`. `MessageID` drives idempotency/dedup. `Payload` is opaque bytes (already-serialized app envelope) — the router never inspects it.
- **`DeliveryOutcome` (VO):** `{Delivered []ConnectionID, Misses []DeliveryMiss}` — the result of a delivery attempt.
- **`DeliveryMiss` (VO):** `{MessageID, UserID, DeviceID, Reason MissReason, NodeID, ObservedAt}`.
- **`MissReason` (enum VO):** `NoConnection` (no online connection at resolve), `SocketGone` (resolved but absent at local dispatch), `InboxOverflow` (shed under backpressure), `PublishFailed`, `RegistryUnavailable`.

### 2.2 Domain rules (pure, unit-testable without infra)

- **Fencing comparison:** `func ShouldRegister(incoming, stored ConnectionEpoch) bool { return incoming.GreaterOrEqual(stored) }` and `func ShouldDeregister(mine, stored ConnectionEpoch, mySocket, storedSocket SocketID) bool { return mine == stored && mySocket == storedSocket }`. These encode the fencing invariant in the domain; Phase 3 executes them atomically in Lua (the Lua is the *authoritative* enforcement; the Go functions are the specification + used by unit tests and by any in-memory fake registry).
- **Sharding:** `func ShardFor(s SocketID, k int) int` — stable FNV hash; pure. Guarantees a socket maps to a fixed shard (per-socket FIFO).
- **Routing-table construction:** `func BuildRoutingTable(conns []Connection, k int) RoutingTable` — dedups by SocketID, groups by NodeID, assigns shard. Pure.

### 2.3 Ports (defined in the application ring, `internal/application/routing/port`)

Interfaces only; domain types only in signatures. (Full signatures below are the design contract — implementations are Phase 5.)

```go
// ConnectionRegistry — the atomic, fenced source of shared truth (Dragonfly-backed).
type ConnectionRegistry interface {
    Register(ctx context.Context, c routing.Connection, ttl time.Duration) (won bool, err error)
    Deregister(ctx context.Context, c routing.Connection) (removed bool, err error)
    LookupByUser(ctx context.Context, u routing.UserID) ([]routing.Connection, error)
    LookupByUsers(ctx context.Context, u []routing.UserID) (map[routing.UserID][]routing.Connection, error) // pipelined
    ConnectionsOfNode(ctx context.Context, n routing.NodeID) ([]routing.Connection, error)                  // reaping
    ReapConnection(ctx context.Context, c routing.Connection) (removed bool, err error)                     // fenced
    RefreshTTL(ctx context.Context, conns []routing.Connection, ttl time.Duration) error                    // batched/pipelined
}

// EpochAllocator — monotonic, atomic per (user, device).
type EpochAllocator interface {
    Next(ctx context.Context, u routing.UserID, d routing.DeviceID) (routing.ConnectionEpoch, error)
}

// ConnectionResolver — user(s) -> RoutingTable, with a local TTL cache in front of the registry.
type ConnectionResolver interface {
    Resolve(ctx context.Context, recipients []routing.Recipient) (routing.RoutingTable, []routing.DeliveryMiss, error)
    Invalidate(u routing.UserID) // local cache eviction (called on register/deregister + invalidation channel)
}

// MessageRouter — orchestrates resolve -> publish; returns outcome incl. misses.
type MessageRouter interface {
    Route(ctx context.Context, msg routing.OutboundMessage) (routing.DeliveryOutcome, error)
}

// RoutingPublisher — publishes one message to a single destination node inbox shard.
type RoutingPublisher interface {
    PublishToNode(ctx context.Context, node routing.NodeID, shard int, env InboxEnvelope) error
}

// TransportAdapter — the pub/sub substrate (Dragonfly). No Redis types leak; payloads are []byte.
type TransportAdapter interface {
    Publish(ctx context.Context, channel string, payload []byte) error
    Subscribe(ctx context.Context, channels ...string) (<-chan TransportMessage, error) // auto-reconnect inside impl
    Close() error
}
type TransportMessage struct { Channel string; Payload []byte }

// NodeDispatcher — owns this node's inbox subscription; hands messages to DispatchInbound.
type NodeDispatcher interface { Run(ctx context.Context) error }

// LocalSocketDispatcher — emit to a LOCAL socket by id (no cross-node). No socket.io types in the signature.
type LocalSocketDispatcher interface {
    EmitLocal(ctx context.Context, socketID routing.SocketID, payload []byte) (found bool, err error)
}

// HeartbeatManager — node lease renewal + batched connection-TTL refresh + node-registry membership.
type HeartbeatManager interface {
    Start(ctx context.Context) error
    TouchConnection(c routing.Connection) // buffered; flushed pipelined (called from client HEARTBEAT)
}

// MissReporter — the ONLY hand-off to the durable/offline path (out of scope). Implemented elsewhere.
type MissReporter interface { ReportMiss(ctx context.Context, m routing.DeliveryMiss) }

// NodeIdentity — stable per-process node id + inbox channel names.
type NodeIdentity interface { NodeID() routing.NodeID; InboxChannels() []string; ShardCount() int }

// Support ports: Clock, IDGenerator (messageId/traceId), Metrics, Tracer, Logger — small, single-purpose.
```

`InboxEnvelope` (application-level DTO, not domain): `{MessageID, SocketID, Payload []byte, TraceID}` — serialized to `[]byte` for the transport.

---

## Phase 3 — Infrastructure Design

`internal/infrastructure/routing/{dragonfly,pubsub,cache,socketio,metrics}`.

### 3.1 Access patterns → schema (derived, not the reverse)

Required lookups: **(1) userId → all connections** (routing hot path), **(2) socketId/connectionId → detail** (cleanup/dedup), **(3) nodeId → all connections** (bulk reaping). Pattern (2) is served **locally** from the node's in-memory table (the node always cleans up its own sockets and holds their epochs), so it needs **no** Dragonfly key — a deliberate omission that removes a reverse-index write per connection.

| Key | Type | Purpose (access pattern) | TTL / lifecycle |
|-----|------|--------------------------|-----------------|
| `reg:user:{userId}` | HASH, field=`deviceId`, val=JSON `ConnRecord{socketId,nodeId,epoch,connId,connectedAt,lastHeartbeatAt}` | **(1)** routing: one `HGETALL` returns all of a user's connections. One **canonical connection per device** (highest epoch wins). | per-field `HEXPIRE` = `ConnTTL` (backstop) |
| `reg:node:{nodeId}` | SET, members=`userId|deviceId|epoch|connId` | **(3)** reaping: `SMEMBERS` → guarded HDEL per member. Epoch-tagged member ⇒ `SREM` removes only this connection. | key `EXPIRE` refreshed with node lease; reaper `DEL`s it |
| `reg:epoch:{userId}:{deviceId}` | STRING counter | monotonic epoch allocation (`INCR`) | long `EXPIRE` (e.g. 24h), refreshed on connect — keeps monotonicity across reconnects; harmless reset when device idle > TTL (no live higher-epoch entry exists) |
| `node:lease:{nodeId}` | STRING (JSON: addr, startedAt) | node liveness | `PX` = `LeaseTTL`, renewed every `LeaseRenew` |
| `node:registry` | SET, members=`nodeId` | enumerate nodes for the reaper | node `SADD` on boot; reaper `SREM` on confirmed death |
| `reap:lock:{nodeId}` | STRING | single-reaper mutex per dead node | `SET NX PX ReapLockTTL` |
| `inbox:{nodeId}:{shard}` | pub/sub channel | data-plane node inbox (K shards) | ephemeral |
| `reg:cache:invalidate` | pub/sub channel | optional resolver-cache invalidation (control plane) | ephemeral |

**Why device-keyed (not socket-keyed) user hash:** bounds per-user entries to O(devices) (typically 1–5), prevents zombie accumulation from flapping clients, and makes the fencing land exactly where the clobber risk is (the device slot). Routing enumerates all fields → all of a user's devices. "Multiple concurrent connections per device" is **tolerated and convergent**: during a reconnect overlap the highest epoch is the routable one; the superseded socket is cleaned by its own (fenced) disconnect or by TTL. This is the correct semantics — `deviceId` is a per-install identity, so two live sockets for one device is an anomaly to converge, not a feature to fan out to.

**Serialization:** `ConnRecord` as compact JSON (Lua-parseable via `cjson` for the epoch compare; human-debuggable). Records are tiny; JSON cost is negligible and avoids a parallel epoch field.

### 3.2 Atomic Lua scripts (executed via the existing `Cache.Eval`)

**`alloc_epoch.lua`** — monotonic, atomic epoch allocation:
```lua
-- KEYS[1] = reg:epoch:{userId}:{deviceId}
-- ARGV[1] = epochKeyTTLSeconds
local e = redis.call('INCR', KEYS[1])
redis.call('EXPIRE', KEYS[1], ARGV[1])
return e
```

**`register.lua`** — compare-before-write (fenced), idempotent:
```lua
-- KEYS[1] = reg:user:{userId}
-- KEYS[2] = reg:node:{nodeId}
-- ARGV[1] = deviceId (hash field)
-- ARGV[2] = recordJSON  (contains "epoch","socketId",...)
-- ARGV[3] = newEpoch
-- ARGV[4] = connTTLSeconds
-- ARGV[5] = nodeMember  ("userId|deviceId|epoch|connId")
-- returns 1 if registered (won), 0 if stale (rejected)
local newEpoch = tonumber(ARGV[3])
local existing = redis.call('HGET', KEYS[1], ARGV[1])
if existing then
  local ok, stored = pcall(cjson.decode, existing)
  if ok and tonumber(stored.epoch) > newEpoch then
    return 0                      -- a newer connection already owns the device slot
  end
end
redis.call('HSET', KEYS[1], ARGV[1], ARGV[2])
redis.call('HEXPIRE', KEYS[1], tonumber(ARGV[4]), 'FIELDS', 1, ARGV[1])
redis.call('SADD', KEYS[2], ARGV[5])
return 1
```

**`deregister.lua`** — conditional (compare-and-delete) delete; **never clobbers a newer reconnect**:
```lua
-- KEYS[1] = reg:user:{userId}
-- KEYS[2] = reg:node:{nodeId}
-- ARGV[1] = deviceId
-- ARGV[2] = myEpoch
-- ARGV[3] = mySocketId
-- ARGV[4] = nodeMember (this connection's, epoch-tagged)
-- returns 1 if hash field deleted, 0 if left in place (newer owns it)
local deleted = 0
local existing = redis.call('HGET', KEYS[1], ARGV[1])
if existing then
  local ok, stored = pcall(cjson.decode, existing)
  if ok and tostring(stored.epoch) == ARGV[2] and stored.socketId == ARGV[3] then
    redis.call('HDEL', KEYS[1], ARGV[1])
    deleted = 1
  end
end
redis.call('SREM', KEYS[2], ARGV[4])  -- always remove our own (epoch-tagged) node member
return deleted
```

**`reap.lua`** — fenced bulk-reap of a dead node's connection (skips devices that reconnected elsewhere):
```lua
-- KEYS[1] = reg:user:{userId}
-- ARGV[1] = deviceId
-- ARGV[2] = deadEpoch
-- returns 1 if removed, 0 if kept (device reconnected with a higher epoch)
local existing = redis.call('HGET', KEYS[1], ARGV[1])
if existing then
  local ok, stored = pcall(cjson.decode, existing)
  if ok and tonumber(stored.epoch) <= tonumber(ARGV[2]) then
    redis.call('HDEL', KEYS[1], ARGV[1])
    return 1
  end
end
return 0
```
The reaper then `DEL reg:node:{deadNode}`, `SREM node:registry {deadNode}`. Reap of many members is **grouped by userId and pipelined**.

**Invariant proven by construction:** the user-hash device slot is only mutated when the incoming epoch ≥ stored (register) or equals mine (deregister) or ≤ dead epoch (reap). Therefore *a reconnect's registry entry is never clobbered by cleanup of a prior connection.* Executed atomically in Dragonfly's single-threaded Lua, so concurrent register/deregister/reap serialize with no read-then-write window in Go.

### 3.3 Heartbeat, liveness, reaper — strategy & op-rate math

Targets: **100k connections/node, many nodes.**

| Parameter | Default | Rationale |
|-----------|---------|-----------|
| `LeaseTTL` | 15 s | node presumed dead after this |
| `LeaseRenew` | 5 s | 3 renews per TTL — tolerates 2 lost renewals |
| `ConnTTL` | 180 s | per-field backstop; long, cheap |
| `ConnRefresh` (batch flush) | 5 s window | coalesce client heartbeats; pipeline |
| `ReapScan` | 10 s | peer scan cadence |
| Crash → invisible bound | **≤ LeaseTTL + ReapScan ≈ 25 s** | the stated reliability bound |

- **Node lease:** 1 `SET PX` every 5 s per node → **0.2 ops/s/node**. Negligible. This is the **primary** liveness signal; crash recovery is automatic via lease expiry + reap — never dependent on graceful disconnect.
- **Connection TTL (backstop), batched:** driven by the **existing client HEARTBEAT** (~30 s cadence, already in the product). Each HEARTBEAT calls `HeartbeatManager.TouchConnection`, which buffers the connection; a flusher pipelines `HEXPIRE` refreshes every 5 s, **grouped by userId** (one `HEXPIRE ... FIELDS n f1..fn` per user hash touched). For 100k conns refreshed within `ConnTTL`, worst case ≈ 100k/180 s ≈ **560 ops/s/node**, pipelined into a few dozen round-trips/s. Never one op per socket per beat.
- **Reaper:** one node holds `reap:lock:{deadNode}` and does the work; `SMEMBERS` + pipelined guarded `HDEL`. For a dead node with 100k conns: 1 `SMEMBERS` + ~100k pipelined `reap.lua` (grouped by user) — a one-time burst, bounded and rate-limited by the reaper. Detection is `O(nodes)` set scan every 10 s (cheap).
- **Cluster aggregate (50 nodes):** lease renew ~10 ops/s; TTL refresh ~28k ops/s pipelined; routing/register/deregister dominate but remain far under Dragonfly's multi-million ops/s ceiling on a single shard. If it ever isn't, Dragonfly scales vertically and the registry can be hash-sharded by `userId` (keys already carry `userId`).

### 3.4 Node inbox transport (implementation shape)

- `TransportAdapter` wraps a **dedicated** go-redis client (separate from the app cache client — pub/sub isolation), with explicit `DialTimeout/ReadTimeout/WriteTimeout`. `Subscribe` opens a `PSubscribe`-free plain `Subscribe` to exactly this node's K inbox channels and returns a fan-in `<-chan TransportMessage`; the impl owns reconnect/re-subscribe and surfaces errors to the logger + `transport_errors_total` metric (fixing the adapter's prior silent-error anti-pattern).
- `NodeDispatcher.Run` reads the fan-in channel, routes each `TransportMessage` to the shard worker matching its channel, which decodes the `InboxEnvelope` and calls `DispatchInbound`.
- **Sharding:** K bounded worker queues; publisher shard = `ShardFor(socketId, K)`. Per-socket FIFO preserved; hot inbox parallelized.
- **Backpressure:** bounded queue per shard; on full → drop + `node_inbox_dropped_total` + `MissReporter(InboxOverflow)`; sustained → readiness degraded.

### 3.5 Local resolution cache (`ConnectionResolver` impl)

- Per-node in-memory `map[UserID]cachedResolution{table, fetchedAt}`, sharded map + `RWMutex` (or `sync.Map`-of-shards), bounded by max-entries with LRU eviction.
- **TTL primary:** default `ResolveCacheTTL = 2 s`. Staleness bound with invalidation **off** = ≤ 2 s.
- **Invalidation signal (control plane):** on register/deregister, publish the `userId` to `reg:cache:invalidate`; all nodes evict that `userId`. Staleness bound with invalidation **on** ≈ pub/sub propagation (ms).
  - **Explicit tradeoff:** the invalidation channel is cluster-wide fan-out — i.e. it reintroduces O(nodes) fan-out, but on the **control plane (connection-churn rate), not the data plane (message rate)**, which is orders of magnitude lower. It is **configurable**: default **on** for correctness of hot users; if churn-driven invalidation traffic ever competes with data-plane pub/sub, switch to **TTL-only** (accept ≤ TTL staleness). Either way, **stale hits self-correct**: a message routed to a node that no longer owns the socket is detected at the destination (`SocketGone`) and reported to the durable path, and the origin evicts on the next resolve.
- **Degradation:** cache miss + registry unreachable → `RegistryUnavailable` miss; cached entries continue to route (bounded staleness). The cache never serves as the *only* correctness mechanism — it is a latency/ops optimization with reported, bounded error.

### 3.6 Ordering & dedup

- **Ordering:** per-socket FIFO via `shard = ShardFor(socketId)` + single consumer per shard + in-order publish. **Per-conversation ordering** is achieved end-to-end by the existing upstream keyed publish (Kafka `Key = aggregateId` routes a conversation through one origin) + the app's monotonic `device_seq` for client reordering — the router guarantees per-(origin, socket) FIFO, which composes to per-conversation order. The router itself makes **no** global ordering claim across origins (documented).
- **Dedup:** `DispatchInbound` holds a bounded, TTL'd `messageId` set (sharded) per node; a duplicate `messageId` for a socket is dropped **silently** (not a miss). This makes duplicate publishes (resolver overlap during reconnect, or any at-least-once upstream redelivery) **idempotent at the edge** — satisfying "duplicate publishes never cause duplicate client emits."

### 3.7 Socket.IO changes

- Run Socket.IO with the **default in-memory adapter** (no Redis adapter) — each node is standalone; cross-node is entirely this component. `LocalSocketDispatcher.EmitLocal` looks up the socket in the namespace's **local** sockets map by id and emits directly; absent → `found=false` (→ `SocketGone`). The existing `Emitter`/`RoomJoiner` and their Redis-adapter dependency are **removed**; rooms are no longer used for cross-node delivery.

---

## Phase 4 — Application Layer

`internal/application/routing/usecase/*`. Use cases are thin orchestration over ports; **no infra types**.

### 4.1 Use cases

- **`RegisterConnection`** (connect): `epoch := EpochAllocator.Next(u,d)`; build `Connection`; add to node-local table; `won := Registry.Register(conn, ConnTTL)`; if `!won` → the local socket is stale (a newer epoch exists) → close it; on success optionally publish invalidation. Runs via the async pool with a timeout; failure logs + schedules a background re-register (soft state).
- **`DeregisterConnection`** (disconnect): remove from node-local table; `Registry.Deregister(conn)` (fenced); publish invalidation. Best-effort; fencing guarantees a delayed/racing deregister can't harm a newer entry.
- **`DeliverMessage`** (the hot path, called by inbound Kafka handlers / any producer): `table, misses := Resolver.Resolve(recipients)`; report `misses` (`NoConnection`); for each `node` in `table.Nodes()` and each shard bucket → `RoutingPublisher.PublishToNode(node, shard, env)`; publish failure → `ReportMiss(PublishFailed)`; return `DeliveryOutcome`. **Cost = O(destination_nodes × shards_touched)**, never O(total_nodes).
- **`DispatchInbound`** (destination node): dedup by `messageId`; `found := LocalSocketDispatcher.EmitLocal(socketId, payload)`; `!found` → `ReportMiss(SocketGone)`; overflow handled upstream in the shard worker.
- **`ReapDeadNodes`**: enumerate `node:registry`; for each with a missing lease, acquire `reap:lock`, `ConnectionsOfNode`, pipelined fenced `ReapConnection`, then delete node keys. Idempotent and safe to run on every node (lock deconflicts).
- **`Liveness`**: drives `HeartbeatManager.Start` (lease renew loop + batched TTL flusher) and the reaper ticker.

### 4.2 Atomicity boundaries

- **All multi-key mutations are single Lua scripts** (register/deregister/reap) — the only atomicity boundary that matters, and it lives in infra. Use cases never do read-modify-write against the registry.
- **Node-local table** mutations are guarded by a small mutex; it is the authoritative source for re-registration and for socket-id lookups (access pattern 2).
- **Resolver cache** writes are last-write-wins with TTL; never a correctness authority.

### 4.3 DI wiring (constructor injection; google/wire optional)

- No globals, no package-level mutable state. Each adapter is constructed with its explicit deps and injected into use cases; use cases injected into the delivery ring (connect/disconnect handlers, the inbox `NodeDispatcher` runner, the reaper ticker).
- `NodeIdentity` is constructed once at boot: `NodeID` from `NODE_ID` env if set, else `{hostname}-{shortULID}` (stable for process lifetime, unique across the fleet); it computes the K inbox channel names. Registered into `node:registry` + lease on start; deregistered on graceful shutdown (and reaped otherwise).
- Config additions (env-driven, following the repo's viper convention): `ROUTING_*` — `INBOX_SHARDS`, `LEASE_TTL`, `LEASE_RENEW`, `CONN_TTL`, `CONN_REFRESH_WINDOW`, `REAP_SCAN`, `RESOLVE_CACHE_TTL`, `RESOLVE_CACHE_MAX`, `DEDUP_TTL`, `INBOX_QUEUE_SIZE`, `CACHE_INVALIDATION_ENABLED`, plus a dedicated `DRAGONFLY_TRANSPORT_*` client block with explicit timeouts.

### 4.4 Integration / migration points (contracts, not implementation)

- **Inbound producers:** every Kafka topic handler and use case that currently calls `port.Emitter.EmitToRoom(deviceRoom, …)` / `EmitToSocket` instead calls `MessageRouter.Route(OutboundMessage{...})`. The device/user targeting they already compute becomes `Recipients`.
- **Connect/disconnect:** `hello.OnConnect` → `RegisterConnection`; the disconnect hook → `DeregisterConnection`. Room joins/leaves are removed.
- **Miss hand-off (the one out-of-scope seam):** `MissReporter` is implemented by the durable path (e.g. publish each `DeliveryMiss` to a `message.delivery.miss` Kafka topic for store-and-forward + push). This design **defines the port and the exact miss points**; it does not implement the durable side.

### 4.5 Observability plan (design)

- **Metrics (RED/USE):** `routing_latency`, `registry_lookup_latency`, `local_emit_latency`, `publish_latency` (histograms); `routing_failures_total`, `delivery_miss_total{reason}`, `stale_cleanup_total`, `heartbeat_failures_total`, `node_inbox_queue_length` (gauge), `node_inbox_dropped_total`, `messages_per_node_total`, `routing_cache_hit_ratio`, `transport_errors_total`, `reap_runs_total`, `registered_connections` (gauge). Exposed on a real `/metrics` endpoint (the prior audit flagged its absence).
- **Logging:** structured, with `messageId` + `traceId` + `nodeId` + `connectionId` correlation, routed through the repo logger (no stderr).
- **Tracing:** a span per stage `resolve → publish → (transport) → local emit`, propagated via `traceId` in the `InboxEnvelope`.
- **Health:** liveness = process up; readiness = Dragonfly (registry + transport) reachable **and** inbox queues not sustained-overflowed.

### 4.6 Testing plan (design — code in Phase 5)

- **Unit (domain/application):** fencing comparisons, `ShardFor`, `BuildRoutingTable`, use-case orchestration with mocked ports (e.g. an in-memory fake `ConnectionRegistry` implementing the same fencing rules).
- **Integration (Dragonfly registry, real server):** reconnect-clobber prevention (old-node deregister after new-node register), conditional delete, node-crash reaping (with fenced skip of a moved device), idempotent registration (retry same epoch), epoch monotonicity.
- **Concurrency:** `go test -race` on concurrent register/deregister/reap and on the resolver cache + inbox shard workers.
- **Load/soak harness (sketch):** spawn N virtual nodes + M virtual connections, drive reconnect storms and message fan-out, and assert the invariants: (a) a single-device message touches exactly one node; (b) after a simulated node kill, its connections vanish within `LeaseTTL + ReapScan`; (c) no duplicate client emits under duplicate publish; (d) no clobbered reconnect; measure routing latency and cache hit ratio under load.

### 4.7 Reliability invariants — how the design satisfies each

| Invariant | Mechanism |
|-----------|-----------|
| A message to one online device touches exactly one node, zero others | Resolver → `RoutingTable` grouped by node → publish only to those node inboxes (§3.4, §4.1) |
| After a crash, all a node's connections become invisible within a bounded, stated time | Node lease expiry + peer reaper, bound **≤ LeaseTTL + ReapScan ≈ 25 s** (§3.3) |
| A reconnect entry is never clobbered by prior-connection cleanup | Epoch fencing in `register`/`deregister`/`reap` Lua (§3.2) |
| Eventually consistent without manual intervention | Soft-state registry + TTL backstop + reaper + node re-registration on recovery (§1.6, §3.3) |
| Duplicate publishes never cause duplicate client emits | `messageId` dedup at `DispatchInbound` (§3.6) |
| No O(node_count) op on the delivery path | Directed publish to destination nodes only; no broadcast/rooms (§1.2, §4.1) |

---

## >>> STOP — Phases 1–4 complete. Awaiting your review/approval before Phase 5 (implementation). <<<

**Open decisions I recommend confirming before implementation:**
1. **Cache invalidation:** default **on** (control-plane fan-out, churn-rate) vs **TTL-only** (≤2 s staleness, zero fan-out). I lean TTL-primary + invalidation-on, both configurable.
2. **Inbox shard count K** (default 4–8) and **queue depth** (8–16k) — tune to target per-node throughput.
3. **Multiple-concurrent-connections-per-device semantics:** confirm the chosen **newest-epoch-wins per device** (tolerate & converge) vs truly fanning out to every concurrent socket of a device. I recommend newest-wins (device = per-install identity).
4. **Transport client isolation:** dedicated Dragonfly client for pub/sub, separate from the app cache client, with explicit timeouts — confirm.

*Phase 6 (architecture review, self-challenge against the invariants, memory/latency optimization) will follow the Phase 5 implementation.*
