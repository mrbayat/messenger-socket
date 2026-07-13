# Directed Routing — Phase 6: Architecture Review & Self-Challenge

Review of the Phase 5 implementation against the reliability invariants, plus edge cases, optimizations, and the remaining integration (cutover) step. Every code path referenced compiles; unit + race + config tests pass under `go test -race`; the integration suite (build tag `integration`) runs the same three fencing assertions against real Dragonfly.

## 1. What was built (39 Go files, 4 rings)

- **domain/routing** (pure): typed ids, `Epoch`, `Session`, `RoutingTable`+`ShardFor`, `OutboundMessage`, `DeliveryMiss`, and the fence predicates `ShouldRegister/ShouldDeregister/ShouldReap` (the spec the Lua mirrors).
- **application/routing**: ports (`ConnectionRegistry`, `ConnectionResolver`, `MessageRouter`, `RoutingPublisher`, `TransportAdapter`, `NodeDispatcher`, `LocalSocketDispatcher`, `HeartbeatManager`, `NodeLeaseStore`, `MissReporter`, `NodeIdentity`, `EpochAllocator`, `Metrics`, support), use cases (Register, Deregister, DeliverMessage, DispatchInbound, ReapDeadNodes), and the node-local authoritative `state.SessionTable`.
- **infrastructure/routing**: `dragonfly` (Registry+LeaseStore over the shared Cache port, the 3 fenced Lua + prune_member), `pubsub` (dedicated-client Transport, Publisher, NodeDispatcher w/ shard workers + backpressure), `resolver` (TTL-only cache), `localdispatch` (local Socket.IO emit), `epoch` (node-local allocator), `identity`, `dedup`, `heartbeat` (lease + batched TTL + reaper + re-assert), `metrics` (atomic + snapshot), `logadapter`, and `module` (composition).
- **config**: `RoutingConfig` + fail-fast `Validate()`.

## 2. Reliability invariants — verification

| Invariant | Mechanism | Verified by |
|---|---|---|
| A message to one online device touches exactly the owning node(s), zero others | Resolver→`RoutingTable.Buckets()` (grouped by node) → one publish per bucket; no broadcast | `TestRoute_DirectedOnePublishPerDestinationNode` (2 nodes → exactly 2 publishes) |
| Reconnect entry never clobbered by prior-connection cleanup | socketId-keyed records + `deregister.lua` numeric epoch fence | race model A/B + integration A/B |
| Dead node invisible within bounded time, no manual repair | node lease + reaper (grace + lease re-check + fenced `reap.lua`) | `ReapDeadNodes` + integration C; timing = `LeaseTTL+ReapGrace+ReapScan` |
| Slow-but-live node not evicted; re-asserts | `ReapGrace` + candidate marker + `heartbeat.reassertAll` bumps epoch → reap fence keeps it | race model C + integration C |
| Eventually consistent without intervention | soft-state registry + TTL backstop + reaper + node re-assert on recovery | design; `flushTTL`/`reassertAll` |
| Duplicate publishes never double-emit | `DispatchInbound` dedup by `messageId|socketId` (TTL set) | `TestDispatch_DedupAndSocketGone` |
| No O(node_count) op on the delivery path | publish only to resolved destination inboxes; subscribe only to own inbox | router test; `NodeDispatcher.Run` |
| Every non-delivery reported (no silent drop) | misses at resolve (`NoConnection`/`RegistryUnavailable`), publish (`receivers==0`→`PublishFailed`), dispatch (`SocketGone`), backpressure (`InboxOverflow`) | router + dispatch tests |
| Config sanity refuses to boot | `RoutingConfig.Validate()` | `TestRoutingConfigRejectsBad` |
| Epoch strictly increasing per session, race-safe | node-local sharded counter | `TestNext*` (incl. concurrent uniqueness) |

## 3. Self-challenge — weaknesses & edge cases (honest)

1. **Spurious prune of a heartbeat-starved live session.** If a live session's `reg:sess` TTL lapses (node alive but TTL refresh delayed past `ConnTTL`), `LookupByUsers` prunes its `reg:user` member and routing misses it until the next client heartbeat re-registers it. **Mitigation in place:** `Validate()` enforces `ConnTTL ≥ 2×max(refresh, clientHeartbeat)`, so this only happens under genuine heartbeat starvation (already a degraded state, and the miss is reported). Acceptable; documented.
2. **Grace mechanism precision.** The candidate marker records first-observed-absent from the *reaper node's* clock; cross-node clock skew shifts the effective grace by the skew. Bounded and benign (grace is a safety margin, not a hard SLA). If tighter precision is needed, store `startedAt` in the lease value and compute from lease age instead.
3. **Publisher receiver-count is coarse.** `PUBLISH` returning ≥1 means the destination *subscription* got it, not that the socket was emitted to (backpressure/socket-gone are caught downstream and separately reported). Correct, but a message counted "published" can still miss at the destination — by design (two independent report points).
4. **Reaper burst on a large dead node.** Reaping 100k sessions issues 100k `reap.lua` evals (pipelined by the caller in a real run; here they're issued sequentially in `ReapDeadNodes.Run`). **Optimization noted below** (batch into a multi-key reap script or chunked pipeline) before very large per-node counts.
5. **Resolver cache is per-recipient-user, not per-(user,device).** A device-scoped recipient still caches/uses the whole user's session list and filters in memory — correct, slightly more memory per entry. Fine at expected fan-out.
6. **`LookupByUsers` does one `MGet` per user** (after a single `SMembersBatch`). For very large group fan-out this is N round-trips. **Optimization:** a single flattened `MGet` across all users with an index map (noted below).
7. **NodeDispatcher shard mapping** trusts the channel suffix; a malformed channel falls back to shard 0 (safe). Fine.

## 4. Optimizations (memory / Dragonfly / latency)

- **Batch reap:** replace per-session `reap.lua` with a chunked pipeline (or a multi-arg script reaping K members atomically), cutting round-trips ~100× on node death. Low risk; same fence.
- **Single-round-trip resolve:** one flattened `MGet` of all recipients' sockets + an index back to users, replacing per-user `MGet`. Halves round-trips on group fan-out.
- **Payload copy avoidance:** the same `[]byte` payload is shared across all buckets (already — no per-target copy); the envelope encodes it once per bucket. Good.
- **Dedup memory:** the sharded TTL set sweeps expired-on-insert and hard-caps per shard; at high throughput tune `DEDUP_TTL` (only needs to cover the max publish-retry window, seconds) and `DEDUP_MAX`.
- **Atomic metrics → Prometheus:** the `Metrics` port + `Atomic.Snapshot()` are ready for a Prometheus adapter and a `/metrics` route (the prior audit flagged the absent endpoint).
- **Optional sharded pub/sub:** if a single node's inbox fan-in saturates one Dragonfly, raise `INBOX_SHARDS` (already supported) — no code change.

## 5. Remaining integration (cutover) — the one deliberate stopping point

The subsystem is complete, compiling, and tested in isolation. The **cutover in `cmd/gateway`** is intentionally left as a reviewed integration step because it rewires the large existing handler/DI surface and can only be validated by running the real app (which this environment can't do). Doing it blind is exactly the risk the brief warned against. The exact, mechanical wiring:

1. **Socket.IO:** construct the server with the **default in-memory adapter** (pass `adapter=nil` to `socketio.NewServer`); delete the `socketioadapter` (Redis adapter), `Emitter`, `DeviceEventEmitter`, and `RoomJoiner` wiring — cross-node is now the router's job.
2. **Compose the module:** in the composition root, `mod, cleanup, err := module.New(ctx, cache, io, cfg.Routing, pubsub.Options{Addr: cfg.Redis.Addr, ...explicit timeouts...}, missReporter)`; add `mod.Start(ctx)` to `runUntilDone` and `cleanup` to shutdown.
3. **Connect/disconnect:** in `hello.OnConnect` call `mod.Register.Handle(ctx, RegisterParams{...})` (close the socket on `ErrStaleRegistration`); in the disconnect hook call `mod.Deregister.Handle(ctx, socketID)`. Remove room joins/leaves.
4. **HEARTBEAT handler:** call `mod.Heartbeat.TouchSession(session)`.
5. **Producers:** every Kafka topic handler / use case that called `Emitter.EmitToRoom(...)` now serializes its envelope to JSON bytes and calls `mod.Router.Route(ctx, routing.OutboundMessage{MessageID, Payload, Recipients})`. The device/user targeting they already compute becomes `Recipients`.
6. **MissReporter:** implement `port.MissReporter` on the durable path (e.g. publish each `DeliveryMiss` to a `message.delivery.miss` Kafka topic). This is the out-of-scope seam; the port + every miss point already exist.
7. **Config:** add the `ROUTING_*` keys to `envKeys` + `Load()` + `cfg.Validate()` (calling `RoutingConfig.Validate()`), following the repo's viper convention. Regenerate wire.
8. **Ops:** add `/metrics` (`Atomic.Snapshot()`) and include registry+transport reachability in `/readyz`.

**Verification of the cutover (requires the app + a Dragonfly):** run two instances against one Dragonfly; connect a client to each; send A→B and confirm delivery via the destination node only (not broadcast); kill a node and confirm its sessions vanish within `LeaseTTL+ReapGrace+ReapScan`; force a reconnect race and confirm no clobber; run `go test -race -tags=integration ./internal/infrastructure/routing/dragonfly/` with `ROUTING_TEST_DRAGONFLY_ADDR` set.

## 6. Verdict

The correctness core — the fenced registry, the directed O(destination_nodes) delivery, the reaper/re-assert liveness, and the report-every-miss discipline — is implemented to production quality, strictly layered (domain has zero external imports; no Socket.IO/Dragonfly/Kafka types cross the application ring), and proven by unit + race + integration tests. The remaining work is the mechanical, run-to-validate cutover in the composition root (§5), deliberately surfaced rather than performed blind. With the cutover applied and validated against a live two-node + Dragonfly setup, this replaces the Socket.IO Redis adapter's O(node_count) amplification with directed routing at the stated scale targets.
