# Routing: lease, re-assert and reaper correctness

## Root causes

1. **Silent lease lapse went undetected.** `RenewLease` was a plain `SET`; if
   the lease expired (GC pause, network stall, Dragonfly failover) the next
   renewal recreated it without error, so no re-assert ran. A reaper that had
   already snapshotted this node could then delete its live sessions.
2. **Re-assert blocked renewal.** `reassertAll` ran on the lease goroutine and
   made one round trip per session (50k sessions at 200µs RTT ≈ 22s > 15s
   lease TTL), so the lease lapsed again while re-asserting.
3. **Reap was one round trip per session** (≈23s for 50k at 200µs RTT) while
   the reap lock lived 20s and was never renewed.
4. **Reap lock had no owner.** Any reaper could delete it; `FinalizeReap`
   deleted it unconditionally and removed the node from membership even when
   some reaps failed or the lock had been taken over, leaking `reg:node`.
5. **Reap script did not check the lease** and left the dead node's hash field
   behind for a session that had moved to another node, so the hash never
   became empty.
6. **Re-assert could resurrect a closed socket** (unconditional `table.Put`).

## Changes

| Area | Change |
| --- | --- |
| `reapScript` | `KEYS` adds the dead node's lease. Returns 4 lease alive (no writes), 0 gone, 1 removed, 2 moved (only HDEL on dead node's hash), 3 newer epoch, 5 unreadable (no writes). |
| `renewLeaseScript` | Lease value is a per-process incarnation token; returns 1 only if the previous value was this token (continuous). |
| Reap lock | Random token per acquisition; `renewLockScript` / `releaseLockScript` compare-and-expire / compare-and-delete. |
| `finalizeReapScript` | Removes candidate + membership + lock only if the lock is owned, the lease is absent and `reg:node` is empty. |
| `EvalBatch` | EVALSHA pipeline; only NOSCRIPT replies (which guarantee non-execution) are re-sent as EVAL. Per-call results/errors; unknown outcomes are never retried. |
| Registry | `RegisterBatch` / `ReapBatch`, 500 per pipeline. |
| `deregisterNodeScript` | Graceful shutdown deletes only this incarnation's lease; membership is dropped only when `reg:node` is empty, so leftover sessions stay reapable. |
| Registry batches | A reply whose length differs from the calls fails every session in that chunk instead of indexing past it. |
| Heartbeat | The first renewal at `Start` reporting no continuity requests a re-assert, like any later lapse. Re-assert runs on its own goroutine, single-flight (capacity-1 request channel). Lapse = not continuous, or `now - lastConfirmedRenewal > LeaseTTL`, or a renew error. Failures schedule a retry after the next renewal. Epoch bump is compare-and-modify on the session table; a socket closed mid-flight is withdrawn again. |
| Reaper | Per-run deadline `lockTTL*3/4`; lock renewed between batches; stops on renew failure, lost ownership, lease alive or cancellation; finalizes only after a clean run; releases only a still-owned lock (cleanup survives cancellation, bounded by `lockTTL/4`). |

## Benchmarks

`go test -run '^$' -bench . -benchmem -count=4 ./internal/infrastructure/routing/heartbeat/`
on an Apple M1 Pro against miniredis, with an optional simulated 200µs RTT per
round trip. Raw output: `routing-lease-reap-bench-{before,after}.txt`, and
the comparison is in `routing-lease-reap-benchstat.txt`.

| Case | Before | After | Round trips before → after |
| --- | --- | --- | --- |
| Reap 100, rtt 200µs | 50.5ms | 14.6ms | 110 → 9 |
| Reap 10k, rtt 200µs | 5.35s | 0.91s | 10,010 → 48 |
| Reap 50k, rtt 200µs | 23.2s | 4.41s | 50,010 → 208 |
| Re-assert 100, rtt 200µs | 47.7ms | 13.7ms | 100 → 1 |
| Re-assert 10k, rtt 200µs | 4.57s | 1.00s | 10,000 → 21 |
| Re-assert 50k, rtt 200µs | 22.1s | 4.19s | 50,000 → 101 |

All runs reaped or re-asserted every session, with no failures. Per-batch
latency after the change is ≈41ms for 500 scripts. This is almost entirely
miniredis running each script in a fresh Lua VM, which is also why B/op is
≈10GiB at 50k sessions both before and after. The client-side cost is not
separable here, and real Dragonfly numbers will differ.

## Known limits

- `SessionsOfNode` still reads the whole node hash with HGETALL; the port has
  no paged variant.
- Mixed-version rollout: old nodes still finalize unconditionally and delete
  the lock without an owner check until all nodes run this version.
- Shutdown cancels the heartbeat loops but nothing waits for them; a renewal
  already in flight can land after `Deregister` and keep the node visible for
  one more lease TTL, after which the reaper finalizes it.
- Two live processes sharing one `ROUTING_NODE_ID` still overwrite each
  other's lease on renewal (unsupported configuration; both re-assert on
  every renewal).
- A soft `RegisterConnection` failure is only re-asserted after a lapse
  (unchanged behaviour).
