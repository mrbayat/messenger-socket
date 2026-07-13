# Directed Routing — Review Round 2 (Lua scripts, schema, reconnect-race test)

**Gate:** this round delivers the corrected Lua scripts (now **three** — `register`, `deregister`, `reap`; `alloc_epoch` dropped for a node-local counter), the full Connection Registry schema, the mandatory resolver prune contract, and the reconnect-race concurrency test — plus the confirmations you asked for. **No Go implementation** is written. I STOP after this and wait for your explicit approval of the Lua scripts before Phase 5.

**Model change from Phase 3 (per your resolved decisions):** fencing is now **per-session (socketId)**, not per-device. A device may hold many concurrent sessions; routing delivers to **all** of them. This makes the registry **session-keyed**, which also lets the primary schema avoid `HEXPIRE` entirely (see §3). This supersedes the device-keyed hash in `directed-routing-design.md` §3.1.

Registry terminology: the stored unit is a **session** (one websocket = one socketId). `deviceId` is the stable client install id (a grouping attribute on the record, never the fencing key).

---

## 1. Schema — derived from the three access patterns

### 1.1 Access patterns → keys

| # | Required lookup | Key | Type | Fields / members | TTL | Notes |
|---|-----------------|-----|------|------------------|-----|-------|
| 1 | **userId → all sessions** (routing hot path) | `reg:user:{userId}` | SET | members = `socketId` | none on the SET (self-empties as its last live member is pruned → Redis auto-deletes empty sets) | resolve = `SMEMBERS` → `MGET reg:sess:{s…}`; keep live records; **MANDATORY** `SREM` of every `nil` (dead) member — see §1.4 |
| 2 | **socketId → detail** (cleanup, dedup, fencing target) | `reg:sess:{socketId}` | STRING (JSON `SessionRecord`) | — | **`EX ConnTTL`** (whole-key; **crash-recovery backstop only**) | authoritative fenced record; also served **locally** by the owning node for its own sessions (no cross-node read needed on the disconnect path) |
| 3 | **nodeId → all sessions** (bulk reaping) | `reg:node:{nodeId}` | HASH | field = `socketId`, value = `"{userId}|{epoch}"` | key `EXPIRE` refreshed with the node lease (backstop) | `HSET` on register **overwrites** the field on re-assert → no duplicate members; reaper `HGETALL` → per-field fenced reap |

`SessionRecord` (JSON, `cjson`-parseable inside Lua; tiny):
```json
{ "userId":"…", "deviceId":"…", "socketId":"…", "nodeId":"…",
  "epoch": 3, "connectedAt": 1720000000, "lastHeartbeatAt": 1720000030,
  "meta": { } }
```

### 1.2 Supporting keys

| Key | Type | Purpose | TTL / lifecycle |
|-----|------|---------|-----------------|
| `node:lease:{nodeId}` | STRING (JSON: addr, startedAt) | node liveness (primary crash signal) | `PX LeaseTTL`, renewed every `LeaseRenew` |
| `node:registry` | SET (members = `nodeId`) | enumerate nodes for the reaper | `SADD` on boot; `SREM` on graceful shutdown / confirmed reap |
| `reap:lock:{nodeId}` | STRING | single-reaper mutex per dead node | `SET NX PX ReapLockTTL` |
| `inbox:{nodeId}:{shard}` | pub/sub channel | data-plane node inbox (K shards, §6) | ephemeral |

**No invalidation channel exists** (see §7). **No `HEXPIRE` is used** in the primary schema (see §3).

### 1.4 ConnectionResolver contract — MANDATORY lazy index prune on every resolve

The `reg:user:{userId}` SET is an index that can outlive its members: a session that dies **by TTL** (node crashed before the reaper ran) or via any path that skips `deregister` leaves a stale `socketId` member behind. Left unpruned, user sets bloat with dead sockets, and both resolve cost and miss rate grow over time. Therefore:

> **Contract:** on **every** `Resolve(userId)`, any `socketId` in `reg:user:{userId}` whose `reg:sess:{socketId}` `MGET` returns `nil` **MUST** be `SREM`'d from the user set. This prune is **not optional** and is part of the `ConnectionResolver` port contract.

**Primary implementation (fits the existing `Cache` port; cluster-safe):** pipelined, race-free because a `socketId` is unique and never re-used —
1. `members := SMEMBERS reg:user:{userId}`
2. `recs := MGET reg:sess:{m…}` for those members (single round-trip)
3. build the live set from non-nil `recs`; collect `dead := {m : recs[m] == nil}`
4. if `len(dead) > 0` → `SREM reg:user:{userId} dead…` (single call, **idempotent** — a failed prune simply retries on the next resolve)

No race: a `nil` at step 2 means that socketId's session record has expired and, because socketIds are never reused, it can never re-appear — so the `SREM` at step 4 can never remove a live member. (A still-live session whose record lapsed only under heartbeat starvation self-heals: its next heartbeat/re-assert re-registers it. This is why **`ConnTTL` (60 s) must stay comfortably larger than the heartbeat-refresh cycle** (~5 s flush of ~30 s client beats → ≥2× margin), so live sessions never expire under normal operation.)

**Optional atomic variant** (single round-trip; needs an array-returning eval, e.g. an `EvalStrings` port method — deferred unless we want it):
```lua
-- KEYS[1] = reg:user:{userId}
-- ARGV[1] = sessKeyPrefix   (e.g. "reg:sess:")
-- returns the JSON records of LIVE sessions; MANDATORY prune of dead members.
-- (single-instance Dragonfly: runtime-computed sess keys are allowed;
--  under a future Redis Cluster, use the pipelined form above or hash-tags.)
local members = redis.call('SMEMBERS', KEYS[1])
local live = {}
for i = 1, #members do
  local rec = redis.call('GET', ARGV[1] .. members[i])
  if rec then
    live[#live + 1] = rec
  else
    redis.call('SREM', KEYS[1], members[i])   -- MANDATORY lazy prune
  end
end
return live
```

### 1.3 Why session-keyed (not device-keyed)

- A device with multiple live sessions is represented as multiple `socketId` members under `reg:user:{userId}` → routing (`MGET` of all) reaches **every** live session. ✔ decision 3.
- Fencing at `socketId` granularity means the compare-and-delete of one session can **never** touch another session of the same device — they are different keys/fields. ✔ decision 3 ("must never evict a different live session of the same device").
- Whole-key TTL on `reg:sess:{socketId}` needs no per-field hash TTL → **no `HEXPIRE` dependency**. ✔ §3.

---

## 2. The three Lua scripts (full text)

All run via the existing `Cache.Eval` (server-side, atomic — Dragonfly executes each script indivisibly, so there is **no read-then-write window in Go**). Epoch comparison uses the record's `epoch`.

### 2.1 Epoch allocation — node-local counter (no Lua; `alloc_epoch.lua` dropped)
**Confirmed decision:** epoch is a **node-local monotonic counter per session (socketId)**, not a Dragonfly key. Because a socketId lives on exactly one node, that node is the *sole* allocator, so a local counter is strictly monotonic-per-session and saves one Dragonfly op per connect (no hot key). A crashed node cannot re-register a socketId it lost with the process, so local monotonicity is authoritative. **On re-assert (§4) the node bumps its local counter**, producing the higher epoch that `register.lua`/`reap.lua` fence on. `alloc_epoch.lua` and the `reg:epoch:{socketId}` key are **removed from the design.** There are now **three** Lua scripts: `register`, `deregister`, `reap`.

### 2.2 `register.lua` — compare-before-write (wins only if `epoch >= stored`)
```lua
-- KEYS[1] = reg:sess:{socketId}
-- KEYS[2] = reg:user:{userId}
-- KEYS[3] = reg:node:{nodeId}
-- ARGV[1] = recordJSON        (contains epoch, socketId, userId, deviceId, nodeId, …)
-- ARGV[2] = newEpoch
-- ARGV[3] = connTTLSeconds
-- ARGV[4] = socketId
-- ARGV[5] = nodeMemberValue   ("userId|epoch")
-- returns 1 if written (won), 0 if rejected (a newer registration of THIS socketId exists)
local newEpoch = tonumber(ARGV[2])
local existing = redis.call('GET', KEYS[1])
if existing then
  local ok, stored = pcall(cjson.decode, existing)
  if ok and tonumber(stored.epoch) > newEpoch then
    return 0                                   -- stale/reordered register; keep the newer one
  end
end
redis.call('SET', KEYS[1], ARGV[1], 'EX', tonumber(ARGV[3]))
redis.call('SADD', KEYS[2], ARGV[4])           -- user -> socketId index (idempotent)
redis.call('HSET', KEYS[3], ARGV[4], ARGV[5])  -- node -> socketId=>"userId|epoch" (overwrite; no dup on re-assert)
return 1
```

### 2.3 `deregister.lua` — compare-and-delete (removes only if the entry still points to this socketId **and** epoch)
```lua
-- KEYS[1] = reg:sess:{socketId}
-- KEYS[2] = reg:user:{userId}
-- KEYS[3] = reg:node:{nodeId}
-- ARGV[1] = socketId
-- ARGV[2] = myEpoch
-- returns 1 if this session was removed, 0 if left in place (a newer epoch owns this socketId)
local existing = redis.call('GET', KEYS[1])
if not existing then
  -- session record already gone (TTL/prior removal): clean indexes idempotently and stop
  redis.call('SREM', KEYS[2], ARGV[1])
  redis.call('HDEL', KEYS[3], ARGV[1])
  return 0
end
local ok, stored = pcall(cjson.decode, existing)
if ok and tonumber(stored.epoch) == tonumber(ARGV[2]) then  -- NUMERIC on both sides
  redis.call('DEL', KEYS[1])                    -- this IS our registration -> remove it + indexes
  redis.call('SREM', KEYS[2], ARGV[1])
  redis.call('HDEL', KEYS[3], ARGV[1])
  return 1
end
-- stored.epoch != myEpoch: a newer registration of this socketId is live -> touch NOTHING
return 0
```
> **Invariant:** a delayed deregister carrying an old epoch can never remove a session re-registered with a higher epoch, and — because the key is the socketId — it can never touch a *different* session of the same device. This is the core clobber-prevention, proven in §9.
>
> **Epoch-comparison audit (all scripts):** the fix above makes `deregister` compare epochs **numerically** (`tonumber == tonumber`), removing the string-vs-number mismatch that would have made compare-and-delete silently never match (e.g. a `3.0` cjson float stringifying to `"3.0" ≠ "3"`), which would have broken explicit deregistration and forced everything onto TTL — a direct violation of the TTL-backstop-only decision. Audit result for the other scripts: **`register`** already compares numerically (`tonumber(stored.epoch) > newEpoch`, with `newEpoch = tonumber(ARGV[2])`) ✔; **`reap`** already compares numerically (`tonumber(stored.epoch) <= tonumber(ARGV[3])`) with `nodeId` as a legitimate string equality ✔. Discipline going forward: every epoch is coerced with `tonumber` on **both** sides before comparison; ids (`socketId`, `nodeId`) are compared as strings.

### 2.4 `reap.lua` — fenced bulk-invalidation of a dead node's session (per socketId; grouped/pipelined by the reaper)
```lua
-- KEYS[1] = reg:sess:{socketId}
-- KEYS[2] = reg:user:{userId}
-- KEYS[3] = reg:node:{deadNodeId}
-- ARGV[1] = socketId
-- ARGV[2] = deadNodeId
-- ARGV[3] = memberEpoch     (epoch recorded in reg:node at snapshot time)
-- returns 1 if reaped, 0 if kept (re-asserted with higher epoch, or now owned by another node)
local existing = redis.call('GET', KEYS[1])
if not existing then
  redis.call('SREM', KEYS[2], ARGV[1])         -- record expired; clean indexes
  redis.call('HDEL', KEYS[3], ARGV[1])
  return 0
end
local ok, stored = pcall(cjson.decode, existing)
if ok and stored.nodeId == ARGV[2] and tonumber(stored.epoch) <= tonumber(ARGV[3]) then
  redis.call('DEL', KEYS[1])
  redis.call('SREM', KEYS[2], ARGV[1])
  redis.call('HDEL', KEYS[3], ARGV[1])
  return 1
end
-- either the session was re-asserted (epoch > memberEpoch) or it moved -> keep it
return 0
```
> **Double fence:** reap only if the session is *still owned by the dead node* (`nodeId` match) **and** *not re-asserted with a higher epoch* (`epoch <= memberEpoch`). Combined with the reap grace + lease re-check (§4), a temporarily-slow node's re-asserted sessions survive.

---

## 3. `HEXPIRE` — out of the primary path (confirmed; probe skipped)

**Confirmed:** `HEXPIRE` is **not used anywhere** in the three Lua scripts. The schema uses **whole-key `SET … EX`** on `reg:sess:{socketId}` — portable to every Redis/Dragonfly build, no per-field hash TTL. Per your instruction the density-optimization hash variant is **not pursued** and the `HEXPIRE` probe is **skipped**; if we ever want the one-fewer-key density later, we run the probe then and add the variant behind it. Nothing in the design depends on `HEXPIRE`.

---

## 4. Reaper safety against a temporarily-slow node

Exact parameters (all config-driven, `ROUTING_*`; defaults shown):

| Param | Default | Role |
|-------|---------|------|
| `LeaseTTL` | 15 s | lease considered expired after this |
| `LeaseRenew` | 5 s | 3 renewals per TTL (tolerates 2 lost renews) |
| `ReapGrace` | 10 s | **extra margin beyond lease expiry** before any reap begins |
| `ReapScan` | 10 s | reaper scan cadence |
| `ConnTTL` | 60 s | per-session whole-key TTL (crash-recovery **backstop only**) |

**Crash-recovery timing (stated once, unambiguously — defaults):**

| Quantity | Formula | Value |
|----------|---------|-------|
| **Time-to-reap-start** (earliest a dead node's reap may begin) | `LeaseTTL + ReapGrace` | **25 s** |
| **Time-to-invisible** (worst case a dead node's sessions stop routing) | `LeaseTTL + ReapGrace + ReapScan` | **35 s** |
| **`ConnTTL`** (independent per-session backstop) | — | **60 s** |

A node is eligible for reaping only when its lease has been **absent for at least `ReapGrace`** beyond expiry — i.e. reaping starts no sooner than **25 s** after the last successful renewal. This absorbs a long GC pause or a brief network blip without evicting a live node's sessions.

**Re-assert (a lapsed-but-live node reclaims authority — the reaper is NOT unconditionally authoritative):**
1. Every node runs a liveness loop. If it detects its **own** lease is missing/near-expiry (renew failed, or transport reconnected — §5), it **re-asserts**: for each session in its authoritative in-memory table it (a) **bumps its node-local epoch counter**, (b) runs `register.lua` with the higher epoch, (c) renews `node:lease`, (d) re-`SADD`s `node:registry`.
2. The bumped epoch **fences** the session against a concurrent reaper: `reap.lua` keeps any session whose `epoch > memberEpoch` (§2.4).

**Reaper protocol (idempotent, deconflicted):**
1. Scan `node:registry`; for each node whose `node:lease` has been absent ≥ `ReapGrace`, `SET reap:lock:{node} NX PX` (only one peer reaps).
2. **Re-check the lease is still absent** after acquiring the lock (closes the "node came back during the scan" race). If the lease reappeared → abort.
3. `HGETALL reg:node:{deadNode}` → for each `socketId → "userId|epoch"`, run `reap.lua` (grouped by userId, **pipelined**). Fenced by `nodeId` + `epoch` (§2.4).
4. Remove only the **specific processed fields** (`reap.lua` does the `HDEL`); do **not** blind-`DEL` `reg:node:{deadNode}` (a re-assert may have added fresh fields). Finally `SREM node:registry {deadNode}` only if the node is confirmed dead and its hash is empty.

The grace is the deliberate price for not evicting slow-but-live nodes; all parameters are tunable (`ROUTING_*`). The **35 s** worst-case invisibility and the independent **60 s** `ConnTTL` backstop are the two numbers to hold in mind — there is no other, conflicting figure anywhere in this design.

---

## 5. Transport — dedicated client, reconnect/resubscribe, and the loss window (HANDLED)

- **Dedicated pub/sub client**, separate from the app cache client, with **explicit** `DialTimeout` / `ReadTimeout` / `WriteTimeout` (config `DRAGONFLY_TRANSPORT_*`). Pub/sub isolation so subscribe/receive load never contends with cache commands, and vice-versa.
- **Subscribe:** on start (and on every reconnect) the node subscribes to exactly its `K` inbox channels `inbox:{nodeId}:{0..K-1}`. The adapter owns auto-reconnect + **re-subscribe**; every transport error is logged (structured) + `transport_errors_total++` (fixing the old adapter's silent-error anti-pattern).
- **The resubscribe loss window is handled at the publisher, not merely documented.** Dragonfly/Redis `PUBLISH` returns the **number of subscribers that received the message**. `RoutingPublisher.PublishToNode` inspects it:
  - `receivers >= 1` → delivered to the destination node's subscription (backpressure/socket-gone handled downstream at the node).
  - **`receivers == 0`** → the destination node is **not currently subscribed** to that shard (resubscribe gap, or node down) → the publisher **immediately `MissReporter.ReportMiss(SocketGone/PublishFailed)`** for those targets. This is the concrete mechanism that surfaces any message aimed at a node during its subscription gap to the durable/offline path.
  - `PUBLISH` error (transport down) → `ReportMiss(PublishFailed)`.
- **On the destination node**, transport reconnect also triggers **re-assert** (§4), since a lost transport connection may have coincided with a lapsed lease.

So every loss path is covered: no subscriber → publisher reports (via receiver-count); subscriber present but queue full → node reports (`InboxOverflow`, §6); socket gone at emit → node reports (`SocketGone`). Nothing is silently dropped.

The `TransportAdapter` port is therefore: `Publish(ctx, channel, payload) (receivers int, err error)` and `Subscribe(ctx, channels…) (<-chan TransportMessage, error)`.

---

## 6. Inbox sharding

- **`K` (shard count) and per-shard queue depth are config-driven, never hardcoded** (`ROUTING_INBOX_SHARDS`, `ROUTING_INBOX_QUEUE_SIZE`). **Default `K = 4`.**
- **Shard key = `socketId`**: `shard = fnv(socketId) % K`. → all messages for a given socketId always land on the same shard, consumed by that shard's single goroutine → **per-socket FIFO** (from a given origin). Confirmed in §8.
- **Shallow queue + drop-and-report over deep buffering.** Per-shard bounded queue is intentionally shallow; on full → **drop, `node_inbox_dropped_total++`, `MissReporter.ReportMiss(InboxOverflow)`** — a 10-s-late real-time emit is worse than a reported miss the durable path can recover. Sustained overflow flips readiness → degraded so the LB sheds new connections.
- **Throughput threshold (when sharding is actually required):** a single inbox channel is consumed by one goroutine doing decode + dedup-check + enqueue. That is comfortable to **~tens of thousands of small messages/sec per node** (dominated by decode + map lookup, no I/O). **Below that, `K = 1` (single channel per node) is correct and simplest.** Shard (raise `K`) only when a node's sustained inbound approaches that single-goroutine ceiling or p99 dispatch latency rises — each shard adds a parallel consumer. Cost of sharding: `K` subscriptions per node and a shard hash per publish (negligible). Default `K = 4` gives headroom without meaningful overhead.

---

## 7. Resolution cache — TTL-only, no invalidation fan-out (confirmed)

- The local resolution cache is **TTL-only** with a **short** TTL (`ROUTING_RESOLVE_CACHE_TTL`, default **2 s**). Staleness bound = the TTL.
- **There is NO invalidation channel of any kind. No broadcast / cluster-wide invalidation is used anywhere in the system.** Any fan-out-to-all-nodes invalidation is explicitly rejected — it would reintroduce the O(N) amplification we are removing.
- **Targeted (point-to-point) invalidation: none.** It would require a per-user "who caches this" subscription registry, which we deliberately do not build. Instead, **stale routing self-corrects and is reported**: a message routed on a stale cache entry to a node that no longer owns the socket is detected at the destination (socket absent → `SocketGone`) or at publish (`receivers == 0`), and reported to the durable path; the origin's entry expires within the TTL. Correctness never depends on the cache — it is a latency/ops optimization with a bounded, reported error.

---

## 8. Ordering — what is guaranteed, and the honest gap

- **Guaranteed: per-session (per-socketId) FIFO from a given origin.** shard = `socketId` → one shard → one consumer goroutine, and a single origin publishes a socket's messages in order → the destination emits them in that order. Confirmed.
- **NOT guaranteed by this component: per-conversation ordering.** Two reasons, flagged rather than hidden:
  1. A user's messages may fan out to **multiple sessions/devices** = multiple socketIds = multiple shards, consumed independently.
  2. Messages of one conversation may be produced by **different origin nodes** unless the upstream pins a conversation to a single origin.
- **Dependency (how per-conversation order is actually achieved end-to-end, outside this component):** the upstream Kafka layer keys by `aggregateId` (one conversation → one partition → one origin, ordered), and the application stamps a monotonic `device_seq` that the **client** uses to reorder across its sessions. This component preserves per-origin/per-socket FIFO, which composes with those to give per-conversation order **only if** the upstream single-origin-per-conversation property holds.
- **Explicit gap:** if strict per-conversation ordering is required **at the transport layer itself** (independent of client reordering and upstream keying), this design does **not** provide it. Raise it now if that is a hard requirement — it would change the shard key and/or add per-conversation sequencing.

---

## 9. Reconnect-race concurrency test (`go test -race`)

This proves the fencing invariants against a self-contained in-memory model whose `Register` / `Deregister` / `Reap` mirror the Lua scripts **exactly** (a single mutex per op = Dragonfly's atomic script execution). It exercises the concrete interleavings under the race detector. The **integration** suite (Phase 5) runs the *same three assertions* against real Dragonfly Lua; this unit-level test proves the *logic and interleavings* with no infra dependency.

> Presented for review as an artifact. On approval it lands at `internal/infrastructure/routing/dragonfly/fence_model_test.go` (self-contained; stdlib + `testing` only).

```go
package fence_test

import (
	"sync"
	"testing"
)

// sessionRec mirrors reg:sess:{socketId}.
type sessionRec struct {
	userID, deviceID, socketID, nodeID string
	epoch                              int64
}

// fakeRegistry mirrors the Lua atomicity: every op takes the single mutex,
// exactly as Dragonfly executes each EVAL indivisibly. Register/Deregister/
// Reap encode the SAME guards as register.lua / deregister.lua / reap.lua.
type fakeRegistry struct {
	mu      sync.Mutex
	sess    map[string]sessionRec         // reg:sess:{socketId}
	userIdx map[string]map[string]struct{} // reg:user:{userId} -> set of socketId
	nodeIdx map[string]map[string]int64    // reg:node:{nodeId} -> socketId -> epoch
}

func newFakeRegistry() *fakeRegistry {
	return &fakeRegistry{
		sess:    map[string]sessionRec{},
		userIdx: map[string]map[string]struct{}{},
		nodeIdx: map[string]map[string]int64{},
	}
}

// Register == register.lua : wins iff newEpoch >= stored epoch for THIS socketId.
func (r *fakeRegistry) Register(rec sessionRec) (won bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if cur, ok := r.sess[rec.socketID]; ok && cur.epoch > rec.epoch {
		return false
	}
	r.sess[rec.socketID] = rec
	if r.userIdx[rec.userID] == nil {
		r.userIdx[rec.userID] = map[string]struct{}{}
	}
	r.userIdx[rec.userID][rec.socketID] = struct{}{}
	if r.nodeIdx[rec.nodeID] == nil {
		r.nodeIdx[rec.nodeID] = map[string]int64{}
	}
	r.nodeIdx[rec.nodeID][rec.socketID] = rec.epoch
	return true
}

// Deregister == deregister.lua : compare-and-delete on socketId + epoch.
func (r *fakeRegistry) Deregister(socketID string, epoch int64) (removed bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	cur, ok := r.sess[socketID]
	if !ok {
		return false
	}
	if cur.epoch != epoch { // a newer epoch owns this socketId -> touch nothing
		return false
	}
	delete(r.sess, socketID)
	delete(r.userIdx[cur.userID], socketID)
	delete(r.nodeIdx[cur.nodeID], socketID)
	return true
}

// Reap == reap.lua : fenced by nodeId AND epoch <= memberEpoch.
func (r *fakeRegistry) Reap(socketID, deadNode string, memberEpoch int64) (reaped bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	cur, ok := r.sess[socketID]
	if !ok {
		return false
	}
	if cur.nodeID == deadNode && cur.epoch <= memberEpoch {
		delete(r.sess, socketID)
		delete(r.userIdx[cur.userID], socketID)
		delete(r.nodeIdx[deadNode], socketID)
		return true
	}
	return false
}

func (r *fakeRegistry) get(socketID string) (sessionRec, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	s, ok := r.sess[socketID]
	return s, ok
}

const iterations = 2000

// A. Cross-session reconnect: cleanup of an OLD session (different socketId)
// must NEVER remove the NEW session of the same device — under any interleaving.
func TestReconnect_DifferentSocket_NotClobbered(t *testing.T) {
	for i := 0; i < iterations; i++ {
		r := newFakeRegistry()
		old := sessionRec{userID: "U", deviceID: "D", socketID: "S_old", nodeID: "A", epoch: 1}
		neu := sessionRec{userID: "U", deviceID: "D", socketID: "S_new", nodeID: "B", epoch: 1}
		if !r.Register(old) {
			t.Fatal("precondition: old must register")
		}
		var wg sync.WaitGroup
		wg.Add(2)
		go func() { defer wg.Done(); r.Register(neu) }()      // reconnect on node B
		go func() { defer wg.Done(); r.Deregister("S_old", 1) }() // delayed cleanup of old
		wg.Wait()
		if _, ok := r.get("S_new"); !ok {
			t.Fatalf("iter %d: NEW session was clobbered by OLD session cleanup", i)
		}
	}
}

// B. Same-socket stale deregister must NEVER remove a session re-registered
// with a HIGHER epoch. Final state must always contain the epoch-2 session.
func TestStaleDeregister_DoesNotRemoveHigherEpoch(t *testing.T) {
	for i := 0; i < iterations; i++ {
		r := newFakeRegistry()
		if !r.Register(sessionRec{userID: "U", deviceID: "D", socketID: "S", nodeID: "A", epoch: 1}) {
			t.Fatal("precondition")
		}
		reassert := sessionRec{userID: "U", deviceID: "D", socketID: "S", nodeID: "A", epoch: 2}
		var wg sync.WaitGroup
		wg.Add(2)
		go func() { defer wg.Done(); r.Register(reassert) }()   // re-assert epoch 2
		go func() { defer wg.Done(); r.Deregister("S", 1) }()   // stale cleanup of epoch 1
		wg.Wait()
		got, ok := r.get("S")
		if !ok || got.epoch != 2 {
			t.Fatalf("iter %d: expected live epoch-2 session, got ok=%v rec=%+v", i, ok, got)
		}
	}
}

// C. Reaping a dead node must NEVER destroy a session re-asserted with a higher
// epoch (slow-node recovery). Final state must always contain the epoch-2 session.
func TestReap_DoesNotRemoveReassertedSession(t *testing.T) {
	for i := 0; i < iterations; i++ {
		r := newFakeRegistry()
		if !r.Register(sessionRec{userID: "U", deviceID: "D", socketID: "S", nodeID: "A", epoch: 1}) {
			t.Fatal("precondition")
		}
		reassert := sessionRec{userID: "U", deviceID: "D", socketID: "S", nodeID: "A", epoch: 2}
		var wg sync.WaitGroup
		wg.Add(2)
		go func() { defer wg.Done(); r.Reap("S", "A", 1) }()  // reaper saw memberEpoch=1
		go func() { defer wg.Done(); r.Register(reassert) }() // node re-asserts epoch 2
		wg.Wait()
		got, ok := r.get("S")
		if !ok || got.epoch != 2 {
			t.Fatalf("iter %d: reaper destroyed re-asserted session; ok=%v rec=%+v", i, ok, got)
		}
	}
}
```

Run: `go test -race ./internal/infrastructure/routing/dragonfly/ -run Test` (once materialized). All three loop 2000× with two concurrent goroutines each, exhaustively hitting both interleavings of every race.

**Why the assertions hold under every interleaving** (the proof the code encodes):
- **A:** `S_old` and `S_new` are distinct keys; `Deregister("S_old",1)` only ever touches `S_old` → `S_new` is invariant. ✔
- **B:** the two interleavings converge to `{S: epoch2}` — either `Register(2)` runs first and `Deregister(1)` no-ops on the epoch mismatch, or `Deregister(1)` removes epoch1 then `Register(2)` re-adds. ✔
- **C:** either `Reap` removes epoch1 then `Register(2)` re-adds, or `Register(2)` runs first and `Reap` keeps it because `epoch2 > memberEpoch1`. ✔

---

## >>> STOP — awaiting your explicit approval of the three Lua scripts before Phase 5 implementation. <<<

**Corrections applied this round:** (1) `deregister.lua` epoch compare is now **numeric on both sides** (`tonumber == tonumber`); full-script audit confirms `register`/`reap` were already numeric. (2) The resolve-path **lazy index prune is now MANDATORY** (§1.4), part of the `ConnectionResolver` contract, idempotent, race-free. (3) Crash-recovery timing stated **once**: reap-start **25 s**, invisibility **35 s**, `ConnTTL` **60 s** — no conflicting figure remains.

**Confirmed decisions folded in:** node-local epoch counter (`alloc_epoch.lua` dropped → **three** Lua scripts); `HEXPIRE` fully out of the primary path (probe **skipped**, hash variant not pursued); transport loss-window via `PUBLISH` receiver-count → `MissReporter`; `K`-shard inbox (default 4, socketId shard key, shallow-queue drop+report); TTL-only resolution cache with **no** invalidation of any kind; per-session FIFO at the transport, per-conversation ordering delegated upstream (Kafka keyed by conversationId + client `device_seq`) and documented as a dependency — **not** implemented here.
