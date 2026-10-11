# Routing: constant round trips for registry lookups

## Problem

`dragonfly.Registry.LookupByUsers` resolves the live sessions of many users
(group fan-out, profile-picture fan-out). It read the user index SETs in one
pipeline, then for **each user** issued its own `MGET` of the session
records, and for **each dead member** (a `reg:user` member whose
`reg:sess` key had expired) ran `prune_member.lua` synchronously, all on
the caller's context:

```
round trips = 1 + U + D      U = users with members, D = dead members
```

A group message to 500 users therefore waited for 501 to 1001 sequential
round trips, all under the caller's ctx deadline, which therefore had to
cover all of them.

## Change

1. **One flattened MGET.** After the `SMEMBERS` pipeline, every member of
   every user is turned into one `reg:sess:*` key list and read with a
   single `Cache.MGet`. Results are mapped back by position. A lookup now
   costs **2 round trips, independent of the number of users** (1 if no
   user has members, 0 for an empty input).
2. **MGET chunking in the adapter.** `cache/redis.Client.MGet` splits key
   lists above 512 into several `MGET`s sent in **one pipeline**, so a huge
   fan-out cannot turn into one giant reply and still costs one round trip.
3. **Background prune.** Dead members are handed to a per-registry
   `pruner` (`dragonfly/pruner.go`):
   - bounded queue (4096); `enqueue` never blocks, overflow is dropped and
     counted;
   - de-duplication of queued and in-flight members, so repeated lookups of
     the same group do not prune the same member twice;
   - batches of up to 256 members run as one pipelined `EvalBatch` of
     `prune_member.lua`, on a detached ctx with a 2 s deadline;
   - failures and drops are logged (`Warn`) instead of discarded with
     `_, _ =`;
   - `Registry.Close` stops intake, flushes what is queued, and waits.
     It is registered in the routing module cleanup.
4. **Port.** `appport.Cache` gains `EvalBatch(ctx, script, []EvalCall)`:
   one pipeline, positional `[]int64`, nil-bulk normalised to 0, the first
   per-call error returned with the other results intact. The five test
   fakes implementing `Cache` got a no-op method.
5. `NewRegistry(cache, log)` takes the routing logger.

### Why the prune can move off the hot path

- The lookup result never depended on the prune: dead members were already
  skipped before it ran.
- The prune exists only because `reg:user:*` SETs have no TTL; it bounds
  their growth. Doing it a little later is fine.
- `prune_member.lua` is self-fencing: it removes the member only if
  `reg:sess:<socket>` is still absent. A socket that re-registered between
  the lookup and the prune keeps its member (covered by a test).
- A dropped or failed prune is harmless: the next lookup that sees the dead
  member enqueues it again.

### Unchanged

- Result shape and content: only users with live sessions, duplicates
  collapsed, corrupt records skipped (and not pruned, because their record
  exists).
- All Lua scripts, keys and TTLs; `Register`, `Deregister`, `Reap`,
  `RefreshTTL`, `SessionsOfNode`.
- The resolver cache in front of the registry.

## Tests

`go test -race` passes for the whole module.

| Test | What it proves |
|---|---|
| `TestLookupByUsers_ReturnsLiveSessionsPerUser` | correct sessions per user, duplicates and unknown users handled |
| `TestLookupByUsers_RoundTripsIndependentOfUserCount` | exactly 2 round trips for 1, 10, 100 and 600 users (1200 keys, past the chunk size), with a dead member per user |
| `TestLookupByUsers_NoMembersCostsOneRoundTrip` | 0 trips for no users, 1 when nobody has members |
| `TestLookupByUsers_DeadMembersSkippedThenPrunedInBackground` | dead members are excluded, the caller pays no extra trip, and they are removed later; empty SETs disappear |
| `TestLookupByUsers_CorruptRecordSkippedNotPruned` | a corrupt record is skipped but its member is kept |
| `TestPruner_KeepsMemberWhoseSessionReturned` | a late prune does not remove a re-registered socket |
| `TestPruner_CloseFlushesAndIsIdempotent` | `Close` drains the queue, can be repeated, and later `enqueue` is a no-op |
| `TestPruner_FullQueueDropsWithoutBlockingAndDedups` | full queue: `enqueue` returns immediately, overflow counted and logged, in-flight member not re-queued |
| `TestPruner_BatchErrorIsLogged` | a failing batch is logged |
| `TestPruner_BatchesUpToBatchMax` | queued members are grouped into batches of at most `batchMax` |
| `TestMGet_PositionalAcrossChunksInOneRoundTrip` | chunked `MGet` stays positional (hits and misses) and uses one round trip at 1, 512, 513 and 1543 keys |
| `TestEvalBatch_PositionalResultsInOneRoundTrip` | positional results, nil-bulk as 0, one round trip, empty batch does no I/O |
| `TestEvalBatch_ReturnsFirstErrorKeepsOtherResults` | per-call script errors surface without losing the other results |

The tests run against miniredis behind a go-redis hook that counts round
trips (one per command or pipeline; the dial handshake is ignored).

## Benchmark

`BenchmarkLookupByUsers` in `internal/infrastructure/routing/dragonfly`:

- miniredis, 2 live sessions per user;
- `dead`: one expired member per user, re-added before every iteration
  (outside the timer);
- `rtt=200µs`: the hook sleeps 200 µs per round trip on the lookup's ctx to
  stand in for the network. Background prune traffic is neither counted nor
  delayed, because it does not hold up the caller;
- `trips/op`: round trips the caller waited for.

Run: Apple M1 Pro, Go 1.25.2, `-count=6`, compared with `benchstat`. The
before run used the unmodified registry with the same harness.

```
go test -run '^$' -bench BenchmarkLookupByUsers -benchmem -count=6 \
  ./internal/infrastructure/routing/dragonfly/
```

Raw output: `docs/routing-registry-lookup-bench-before.txt`,
`docs/routing-registry-lookup-bench-after.txt`.

### Round trips per lookup (exact)

| users | live: before | live: after | dead: before | dead: after |
|---:|---:|---:|---:|---:|
| 1 | 2 | 2 | 3 | 2 |
| 10 | 11 | 2 | 21 | 2 |
| 100 | 101 | 2 | 201 | 2 |
| 500 | 501 | 2 | 1001 | 2 |

### Latency with simulated network (`rtt=200µs`, median)

| users | live: before | live: after | dead: before | dead: after |
|---:|---:|---:|---:|---:|
| 1 | 0.69 ms | 0.69 ms (~) | 1.12 ms | 0.69 ms (−38%) |
| 10 | 3.91 ms | 0.85 ms (−78%) | 8.09 ms | 1.14 ms (−86%) |
| 100 | 36.2 ms | 2.46 ms (−93%) | 81.5 ms | 8.77 ms (−89%) |
| 500 | 181 ms | 8.43 ms (−95%) | 385 ms | 30.6 ms (−92%) |

### Latency without simulated network (`rtt=0`, median)

| users | live: before | live: after | dead: before | dead: after |
|---:|---:|---:|---:|---:|
| 1 | 102 µs | 77 µs (−25%) | 245 µs | 152 µs (−38%) |
| 10 | 543 µs | 181 µs (−67%) | 1.72 ms | 0.93 ms (−46%) |
| 100 | 5.42 ms | 1.55 ms (−71%) | 18.9 ms | 7.17 ms (−62%) |
| 500 | 26.3 ms | 6.77 ms (−74%) | 106 ms | 30.2 ms (−72%) |

All differences except users=1/live are significant (p=0.002, n=6).
`allocs/op` falls 18–54% except users=1/live (+1 alloc).

### Reading the numbers

- **Round trips are the result that transfers to production.** They are
  exact and independent of the machine: from `1 + U + D` to 2.
- Absolute times are from loopback miniredis, not Dragonfly. With real
  network latency, the saving per lookup is about `(U + D − 1) × RTT`.
- `time.Sleep(200µs)` on macOS actually sleeps about 350 µs, so the
  `rtt=200µs` times overstate the network share on both sides equally.
- miniredis runs in the benchmark process, so `B/op`, `allocs/op` and
  `dead` timings also include server-side work and the background pruner
  competing for CPU. The remaining milliseconds at 500 users after the
  change are mostly miniredis executing 500 `SMEMBERS` and a 1000-key
  `MGET`; some variants have a wide spread (±89–104%) for the same reason.

## Operational notes

- **Cluster mode.** One `MGET` across many keys works because Dragonfly runs
  as a single node here (`redis.NewClient`). If it moves to cluster mode,
  replace `MGET` with pipelined `GET`s (still one round trip per node).
- **Shutdown order (pre-existing).** `app.shutdown()` closes the Redis
  client before the Wire cleanup runs the routing module cleanup. The final
  prune flush in `Registry.Close` then fails with `ErrClientClosed` and logs
  one warning. Nothing is lost (the members are pruned on a later lookup).
  The existing lease `Deregister` in the same cleanup has the same problem.
  Not changed here.
- **Close is race-free.** `cache/redis.Client` keeps `inner` immutable and
  marks closing with an atomic flag, so background users (heartbeat loops,
  the pruner) can run while `Close` is called. A command that races with
  `Close` gets `ErrClientClosed`, which is now `redis.ErrClosed`.
- **Observability.** Prune failures and drops are logged. There is no
  metric yet. If dead-member volume matters, a counter for
  pruned/dropped/failed is the next step.

## Files

- `internal/application/port/cache_port.go`: `EvalBatch`, `EvalCall`, `MGet` doc.
- `internal/infrastructure/cache/redis/client.go`: chunked `MGet`, `EvalBatch`, `Wrap`.
- `internal/infrastructure/routing/dragonfly/registry.go`: flattened lookup, `NewRegistry(cache, log)`, `Close`.
- `internal/infrastructure/routing/dragonfly/pruner.go`: background pruner (new).
- `internal/infrastructure/routing/module/module.go`: logger and `registry.Close` wiring.
- Tests: `dragonfly/{harness,registry,bench}_test.go`, `cache/redis/batch_test.go`, `EvalBatch` on five `noopCache` fakes.
