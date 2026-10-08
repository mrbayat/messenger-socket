# Per-Event Rate Limiter (ADR + operator guide)

Throttles specific Socket.IO **events** (not the HTTP handshake, not the
connection) per **user** and per **IP**, across N horizontally-scaled
instances. Connection-level protection (`limit-conn`, `limit-count`) is
APISIX's job; APISIX cannot see Socket.IO frames after the WebSocket
upgrade, so per-event limiting lives here.

## Layering (Clean/Onion)

| Ring | Package | Responsibility |
|------|---------|----------------|
| Domain | `internal/domain/ratelimit` | `Rule`, `Decision`, `LeaseResult`; ports `RateLimiter`, `TokenBucketStore`, `Registry`, `Metrics`. No infra imports. |
| Application | `internal/application/ratelimit` | `Service` — owns **fail-open** + metrics + sampled logging. Depends only on domain ports. |
| Infrastructure | `internal/infrastructure/ratelimit` | `RedisTokenBucketStore` (L2 + embedded Lua), `InMemoryLeaseCache` (L1), `TieredRateLimiter`, `AtomicMetrics`. |
| Interface/delivery | `internal/interfaces/socketio/ratelimit` | `client.Use` middleware + header/IP helpers. |
| Composition | `cmd/gateway` | `provideRateLimitRegistry` + hand-wiring in `wire_gen.go`, attached in `registrar.Install`. |

Dependency rule holds: interface → application → domain; infrastructure → domain.

## The two-tier algorithm

**L2 (authoritative, Redis):** one atomic **token bucket per key**,
implemented as a single Lua script (`token_bucket.lua`) run via
`redis.NewScript(...).Run()` (EVALSHA with automatic `NOSCRIPT`→`EVAL`
fallback). The script refills using **Redis's own clock** (`TIME`) — never
a Go timestamp — so it is immune to clock skew across the N instances.
Keys auto-expire (`PEXPIRE`) so cold keys evict themselves.

```
rl:{event}:u:{userID}    per-user bucket (primary limit)
rl:{event}:ip:{ip}       per-IP bucket   (coarser safety-net, ×ipMultiplier)
```

**L1 (per-instance, in-memory): batched token leasing.** Instead of hitting
Redis per event, each instance **leases a batch of up to `B` whole
tokens** from the global bucket and hands them out locally:

1. **Hot path** — if the local lease has `≥ cost` tokens and is unexpired:
   decrement and **ALLOW** with **zero Redis I/O and zero heap allocation**.
2. **Miss** — lease `min(B, available)` tokens from L2 (one round-trip),
   refill L1, retry locally. If still short → **REJECT** with the
   `retry_after` L2 returned.

Leases are short-lived (`leaseTTL`, default 1s); unused tokens are
discarded on expiry (no hoarding across idle periods).

**Composition:** evaluate the **user** bucket first, then the **IP**
safety-net; reject on the first exhausted dimension and report
`limitedBy: "user"|"ip"`. IP is derived from the user rule ×`ipMultiplier`
(default 3) because a NAT/CGNAT/shared network legitimately hosts many users.

## The approximation / overshoot tradeoff

Because tokens are **leased out of the single global bucket**, the total
handed out can never exceed the global capacity — so **`allowed ≤ capacity`
always holds**, even under N instances hammering one key (proven by
`TestTieredConcurrentSingleKey` and `TestMultiInstanceAggregate`).

The only imprecision is **leased-but-unused** tokens sitting in an
instance's L1: up to `B × (active instances)` tokens can be "in flight"
and briefly unavailable to others. This is a **bounded, benign** slack for
chat, tuned by `B`:

- `B = 1` → strict per-event L2 check (every event is a Redis round-trip),
  zero slack, maximum accuracy, maximum Redis load.
- larger `B` → fewer round-trips, more speed, slack up to `B × instances`.

Default `B = 8` is a good chat balance.

There is also a minor sequential-bucket effect: a user token is consumed
before the IP bucket is checked, so an event rejected *by IP* has already
spent a user token. Inherent to ordered token buckets; negligible for chat.

## Failure behavior — fail-open

If Redis is unreachable or a lease exceeds `l2Timeout` (default 50ms), the
limiter **allows** the event, increments the `fail_open` metric, and emits
a sampled `warn` log. **Availability wins over strictness** — a Redis blip
must never freeze the chat. Owned entirely by the application `Service`;
the domain/infra limiter just returns the error.

## Performance

Hot path (`-benchmem`, Apple M-series):

```
BenchmarkL1HitTryConsume-10    34M    ~34 ns/op    0 B/op   0 allocs/op
BenchmarkTieredAllowWarm-10     5M   ~223 ns/op    0 B/op   0 allocs/op
```

- Zero allocations on the allow path: the L1 map is keyed by a comparable
  `bucketKey` struct (no `rl:...` string built on hits — only on an L1 miss),
  and per-entry state is `sync/atomic` (no per-key mutex).
- No global mutex: the L1 is sharded into 256 stripes.
- Bounded memory: an idle sweeper drops expired leases and a per-shard cap
  evicts on insert, so millions of distinct users/IPs over time stay bounded.

## Delivery semantics

- Rejection **does not disconnect**. It emits a `rate_limit_exceeded`
  client event `{event, limited_by, retry_after}`, answers the event's
  **ack** if present (so `emitWithAck` clients don't hang), and drops the
  event via `next(errRateLimited)` (a sentinel that is NOT wired to a
  disconnect — only auth violations disconnect).
- Identity (`userID`, `ip`) is bound **once at connect** from the
  authenticated session (`X-User-Id` / `X-Real-Ip`, injected by APISIX's
  `jwt-header-injector`) — never read from event payloads.
- Unlisted events pass through unlimited; reconnect storms are APISIX's
  concern and never penalized here.

## Observability

`domain.Metrics` port → `AtomicMetrics` (lock-free counters + latency
histogram; `Snapshot()` for export). Counts allowed/denied (+`limitedBy`),
L1 hits, L2 leases, L2 errors, fail-opens, and decision latency. A
Prometheus adapter drops in behind the same `Metrics` interface
(`CounterVec`/`HistogramVec` to retain the per-event label). Denials and
fail-opens are **sampled** in logs to avoid floods under abuse/outage.

## Configuration (env — see `.env.example`)

| Env | Default | Meaning |
|-----|---------|---------|
| `RATELIMIT_ENABLED` | `true` | Master toggle (off → middleware not installed). |
| `RATELIMIT_LEASE_BATCH` | `8` | `B` — tokens leased per L1 miss. |
| `RATELIMIT_LEASE_TTL` | `1s` | L1 lease validity. |
| `RATELIMIT_L2_TIMEOUT` | `50ms` | Per-call Redis deadline → fail-open. |
| `RATELIMIT_KEY_TTL` | `10m` | Idle expiry of L2 bucket keys. |
| `RATELIMIT_L1_MAX_KEYS` | `1000000` | L1 entry cap. |
| `RATELIMIT_L1_SWEEP_INTERVAL` | `30s` | L1 idle-eviction cadence. |
| `RATELIMIT_IP_MULTIPLIER` | `3` | IP safety-net generosity vs user. |
| `RATELIMIT_USER_ID_HEADER` / `RATELIMIT_REAL_IP_HEADER` | `X-User-Id` / `X-Real-Ip` | Handshake identity headers. |
| `RATELIMIT_REJECT_ON_MISSING_USER` | `true` | Disconnect if identity absent. |
| `RATELIMIT_DENY_LOG_SAMPLE_N` / `RATELIMIT_FAIL_OPEN_LOG_SAMPLE_N` | `100` / `20` | Log 1 in N. |
| `RATELIMIT_SEND_CAPACITY` / `RATELIMIT_SEND_REFILL_PER_SEC` | `10` / `5` | `DIRECT_MESSAGE_SEND` rule. |
| `RATELIMIT_MUTATE_CAPACITY` / `RATELIMIT_MUTATE_REFILL_PER_SEC` | `5` / `1` | edit/delete rule. |
| `RATELIMIT_DEFAULT_CAPACITY` / `RATELIMIT_DEFAULT_REFILL_PER_SEC` | `0` / `0` | Catch-all (0 = unlimited). |

Per-event rules map onto real event constants in
`cmd/gateway/providers.go:provideRateLimitRegistry` — add an override by
adding one map entry there. Every registered handler's event must have an
entry: startup fails otherwise, so a new handler cannot ship unlimited.

## Wiring (matches the composition root)

Hand-wired in `cmd/gateway/wire_gen.go` beside the other config-driven
components:

```go
rateLimitConfig := config.RateLimitCfg(configConfig)
rateLimitRegistry, err := provideRateLimitRegistry(rateLimitConfig, v2) // v2 = registrars
// ... error/cleanup chain ...
rateLimitStore, cleanup9, err := ratelimitinfra.NewRedisTokenBucketStore(
    ctx, redisConfig, rateLimitConfig.KeyTTL, rateLimitConfig.L2Timeout)
// ... error/cleanup chain ...
rateLimitLeaseCache := ratelimitinfra.NewInMemoryLeaseCache(
    rateLimitConfig.LeaseTTL, rateLimitConfig.L1MaxKeys, rateLimitConfig.L1SweepInterval)
rateLimitMetrics  := ratelimitinfra.NewAtomicMetrics()
rateLimitTiered   := ratelimitinfra.NewTieredRateLimiter(
    rateLimitRegistry, rateLimitLeaseCache, rateLimitStore, rateLimitMetrics, rateLimitConfig.LeaseBatch)
rateLimitService  := ratelimitapp.NewService(
    rateLimitTiered, rateLimitMetrics, rateLimitConfig.Enabled,
    rateLimitConfig.DenyLogSampleN, rateLimitConfig.FailOpenLogSampleN)
// app.RateLimit = rateLimitService; app.RLRejectOnMissingUser = ...
// cleanup: rateLimitLeaseCache.Stop(); cleanup9()  (store client)
```

`registrar.Install` attaches the middleware AFTER the auth middleware
(identity from the session store), so only authenticated events are limited.

## Tests

```
go test ./internal/.../ratelimit/... -race          # unit + concurrency + fail-open
go test ./internal/infrastructure/ratelimit/ -bench . -benchmem
# Real Redis Lua (atomicity / TIME refill / TTL), skipped otherwise:
RATELIMIT_TEST_VALKEY_ADDR=127.0.0.1:6379 go test ./internal/infrastructure/ratelimit/ -run Redis
```

- domain: rule math, IP derivation, decision composition, registry pass-through.
- L1: consume/expiry, grant accumulation, eviction cap, sweeper, concurrency (`-race`).
- tiered: pass-through, **user-then-IP** composition, weighted cost, single-key
  concurrency (`allowed ≤ capacity`), **multi-instance** aggregate, store-error propagation.
- application: fail-open, disabled pass-through, deny metering.
- benchmarks: L1-hit path & warm `Allow` at **0 allocs/op**.

> **Notes / caveats.** Prometheus and miniredis are not vendored in this
> module, so metrics ship as the dependency-free `AtomicMetrics` (a
> Prometheus adapter is a drop-in behind `domain.Metrics`) and the L2 Lua
> is covered by the env-gated integration test above rather than an
> in-process fake-redis. The offline suite (`go test ./... -race`) is fully
> green without external services.
```
