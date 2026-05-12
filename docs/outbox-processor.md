# Transactional Outbox Processor

> Multi-instance, horizontally-scalable outbox processor backed by PostgreSQL
> `FOR UPDATE SKIP LOCKED`. No Redis locks. No leader election. No singleton
> workers. Safe across dozens of replicas in Kubernetes.

---

## 1. Architecture

### 1.1 Why `FOR UPDATE SKIP LOCKED` is the right primitive

PostgreSQL's `SELECT ... FOR UPDATE` acquires a **row-level exclusive lock**
on every row the query returns. The lock lives for the duration of the
**transaction**, not the session — `COMMIT` or `ROLLBACK` releases it
instantly. While that lock is held, any other transaction that tries to take
a conflicting lock on the same row will block until the lock is released
(default `FOR UPDATE` behaviour) or fail with `SQLSTATE 55P03` (`FOR UPDATE
NOWAIT`).

`SKIP LOCKED` is the third mode. Instead of blocking or failing on a locked
row, the query **silently skips it** and returns the next row whose row-level
lock can be acquired. Critically, this happens inside PostgreSQL's storage
layer — the engine evaluates each candidate row's MVCC lock state during the
scan and emits only the rows it could lock. There is no application-level
race window between "the planner decided this row was free" and "the executor
tried to lock it"; the two are the same step.

The practical consequence is that **N concurrent pollers naturally partition
the workload** without any coordination service:

- Pod A runs `BEGIN; SELECT ... FOR UPDATE SKIP LOCKED LIMIT 10;` and walks
  away with row locks on the first 10 unlocked PENDING rows.
- Pod B runs the same query concurrently. It scans the same index, sees pod
  A has locked rows 1–10, skips them, and returns rows 11–20.
- Pod C arrives and gets 21–30.
- No pod ever sees the same row another pod is processing. No pod ever
  blocks waiting for another pod's batch.

The "coordination" is the PostgreSQL lock manager, which is already paying
for itself on every query the database serves. There is no extra network
round-trip, no extra service to operate, no extra failure mode introduced
specifically for this pattern.

### 1.2 How `SKIP LOCKED` prevents duplicate processing

A concrete two-pod walk-through. Assume the outbox table has 30 PENDING
rows at `t=0`:

| Time | Pod A | Pod B | Database state |
|---|---|---|---|
| `t=0` | `BEGIN; SELECT … FOR UPDATE SKIP LOCKED LIMIT 10` → claims rows 1–10 | (idle) | Rows 1–10 row-locked by pod A's xid. |
| `t=1` | (publishing batch) | `BEGIN; SELECT … FOR UPDATE SKIP LOCKED LIMIT 10` → claims rows 11–20 | Rows 1–10 locked by A; rows 11–20 locked by B. |
| `t=2` | `UPDATE … SET status='PUBLISHED' WHERE id = ANY(...)` then `COMMIT` | (publishing batch) | Rows 1–10 status=PUBLISHED; locks released. Rows 11–20 still locked by B. |
| `t=3` | starts new poll, claims rows 21–30 | `UPDATE … COMMIT` | Rows 1–20 PUBLISHED; rows 21–30 locked by A. |
| `t=4` | `UPDATE … COMMIT` | starts new poll, returns 0 rows (all done) | All rows PUBLISHED. |

At no point did the application coordinate. At no point did two pods touch
the same row. At no point did one pod block on another. **The database is
the coordinator.** This is the entire architectural payoff.

The invariant that makes this work: after `COMMIT`, the row's `status` is
`PUBLISHED`, so the next polling cycle's `WHERE status = 'PENDING'` filter
excludes it permanently. The status field is the persistence-side
acknowledgement that the row's work is done.

### 1.3 Internal PostgreSQL row-locking mechanics

At the storage layer, each heap tuple (row) carries an MVCC header that
includes:

- `xmin` — the transaction id (xid) that created this version.
- `xmax` — the xid that deleted/updated/locked this version (zero when none).
- An `infomask` bitfield encoding lock state.

`SELECT ... FOR UPDATE` writes the current transaction's xid into `xmax`
and sets `HEAP_KEYS_UPDATED` / lock-mode flags in the infomask. Crucially,
**no data is rewritten** — only the header changes. The row is still readable
by other transactions (PostgreSQL's MVCC isolation handles that); it is only
write-locked.

When another transaction's `SELECT ... FOR UPDATE SKIP LOCKED` query scans
this row, the executor checks `xmax` against the cluster's active-transaction
list. If `xmax` is alive and the lock mode conflicts with what we're trying
to take, the row is **skipped** rather than queued. The skip cost is a few
nanoseconds of in-memory pointer chasing — no I/O.

On `COMMIT` or `ROLLBACK`, the transaction enters the appropriate state in
the cluster's transaction table. `xmax` is **not** cleared — it stays set
on the row's header. But subsequent transactions, when checking it,
discover the locker has committed/rolled back and treat the row as
unlocked. The header gets cleaned up lazily during the next `VACUUM` pass
on that page.

A practical consequence: an enormous backlog of PUBLISHED rows still
imposes index maintenance and storage cost, but **does not** slow down
the claim path, which operates against the partial index over PENDING
rows only.

### 1.4 Why this beats Redis locks, leader election, and in-memory mutexes

| Approach | Coordination cost per claim | Failure mode | Operational complexity |
|---|---|---|---|
| **Redis distributed lock** (`SET NX EX`, Redlock) | Two Redis round-trips minimum (acquire + later release) per batch | Lock holder dies mid-batch → wait for the TTL to expire → next claimer wakes up; under TTL boundaries, two pods can briefly both believe they hold the lock (split-brain). Clock skew between pods amplifies this. | Redis becomes a critical-path dependency for the outbox path; Redis outage means no outbox processing. |
| **Leader election** (etcd lease, Raft, Kubernetes Lease object) | One node does all the work; others sit idle. | Re-election storms when the leader's lease expires; the entire processing pipeline is gated on lease renewal succeeding every few seconds. | Heavy operational burden; needs a strongly-consistent lease store; debugging a leader-election outage is painful. |
| **In-memory mutex** | Zero across goroutines; **infinite** across pods (it cannot coordinate). | Doesn't coordinate at all across pods — broken from the start. The first time you scale to two replicas, every message is published twice. | N/A — it's a bug. |
| **PostgreSQL `SKIP LOCKED`** | Zero extra: we were already going to query the table. The lock is acquired on the same scan. | Pod death triggers an immediate server-side rollback on TCP close; locks released; another pod claims the rows. No TTL window, no waiting, no clock skew. | Zero extra: PostgreSQL is already a critical-path dependency for the application; this just uses one more SQL clause. |

The clincher: the outbox table is in PostgreSQL anyway (that's the whole
point of the pattern), so the database is on the critical path no matter
what. Routing coordination through the same critical path costs nothing
extra and inherits PostgreSQL's well-understood failure semantics.

### 1.5 Crash recovery

Three scenarios cover the failure space.

**Scenario A — pod crashes BEFORE Kafka publish.**

The transaction has begun, rows are row-locked, the publish loop hasn't
sent a single message yet. The pod's process dies (OOM kill, SIGKILL,
node failure).

PostgreSQL's backend process for that pod detects the broken TCP connection
(via TCP RST, FIN, or its `tcp_keepalives_idle` timeout). The backend
issues a server-side rollback. All row locks held by that transaction are
released. The rows still have `status = 'PENDING'`, so they are again
eligible for the partial index and any pod's next polling cycle will
claim them.

**Outcome:** zero duplicates, zero data loss. Recovery is bounded by
PostgreSQL's TCP-keepalive timeout (default ~2 hours, but can and should be
tuned to seconds for outbox workloads — see operational tuning below).

**Scenario B — pod crashes AFTER Kafka publish but BEFORE transaction commit.**

The processor sent the message to Kafka, the broker acknowledged it
(`acks=all`, all ISR replicas have the data), and the message is now
durably in the topic. But the pod died before running the `UPDATE … SET
status = 'PUBLISHED'` statement or before `COMMIT` reached the disk WAL.

PostgreSQL rolls back the transaction as in Scenario A. The row goes back
to `PENDING`. Another pod will claim it and publish it again. **The Kafka
topic now has a duplicate.**

This is the **at-least-once** semantic that the outbox pattern delivers.
It is fundamental to the design — no purely SQL-coordinated approach can
guarantee at-most-once delivery across the SQL/Kafka boundary, because the
two systems' commits are independent. The combination that closes the gap
to effectively-once is:

1. **Producer-side idempotence** (`enable.idempotence=true` /
   `cfg.Producer.Idempotent = true` in Sarama). The broker dedups by
   `(producer-id, sequence-number)` within a producer session.
2. **Consumer-side deduplication**, keyed by the outbox row's `id`
   (carried as a Kafka message header `x-outbox-id`). The consumer
   maintains a small "seen-ids" cache (Redis with a TTL is the typical
   choice) and drops duplicates.

The producer-side guarantee covers retries within one producer session.
The consumer-side guarantee covers duplicates across producer-session
boundaries (e.g., after a pod restart, the new producer has a new
producer-id and the broker can't dedup against the previous session).
Both together give effectively-once for downstream business logic.

**Scenario C — pod crashes AFTER commit but BEFORE the next iteration.**

The work is done. The row is `PUBLISHED`. The transaction is committed.
The pod dies. A replacement pod starts and polls — the row is no longer
in the partial index, so it is never returned. Zero impact.

### 1.6 Behavior under heavy concurrency

The architecture scales linearly up to the PostgreSQL lock-manager's
capacity. With `N` pods running `W` worker goroutines each, the database
sees `N × W` concurrent claim transactions. Because `SKIP LOCKED` skips
locked rows rather than waiting, **no claimer ever blocks another
claimer**. The only contention is on the partial index's leaf pages,
which PostgreSQL handles efficiently (B-tree page locks are
short-duration, sub-millisecond).

There is no thundering-herd risk. Each polling cycle deterministically
partitions the available work — the first pod to scan grabs the oldest
N rows, the next pod grabs the next N, and so on. The polling interval
acts as a natural rate limiter: pods don't issue claim queries faster
than `1 / PollInterval` times per worker.

At very high sustained throughput (10K+ msg/sec), additional optimisations
become worthwhile:

- **Tighten `tcp_keepalives_idle`** on the Postgres server so dead-pod
  detection happens in seconds rather than hours.
- **Partition the `outbox_messages` table** by `created_at` (daily or
  weekly ranges). Old PUBLISHED partitions can be `DROP`ed instead of
  `DELETE`d, eliminating the VACUUM pressure entirely.
- **Shard the claim query** by hashing `aggregate_id` so each worker
  claims from a specific bucket. This reduces hot-page contention on
  the partial index at the cost of slightly imperfect FIFO across
  buckets.
- **Use a dedicated outbox-processor deployment** separate from the
  business-write deployment. The two have different scaling profiles.

### 1.7 Inflight Kafka publishing during graceful shutdown

On `SIGTERM`, the processor's root context is cancelled. The worker loops
observe `<-ctx.Done()` and stop **issuing new** polling queries; they do
**not** roll back transactions that are already in flight.

A worker that is mid-`processBatch` continues:

1. Publishing the already-claimed batch to Kafka.
2. Running the status `UPDATE`.
3. Committing the transaction.
4. Returning from `processBatch`.

Then the next iteration's `select { case <-ctx.Done(): return }` fires and
the worker exits.

This requires a **bounded shutdown timeout** wired into the application's
errgroup or lifecycle manager. Match it to Kubernetes'
`terminationGracePeriodSeconds` (commonly 30s). If the shutdown timeout is
exceeded mid-publish, the publish-context-with-timeout fires, the Kafka
`SendMessage` call fails with `context.DeadlineExceeded`, the transaction
rolls back, and the rows return to PENDING. This is the same recovery
path as Scenario A above — another pod (likely the replacement that
Kubernetes is bringing up) picks the work up.

### 1.8 Why "publish then commit" is the correct shape

The outbox pattern's core invariant is that **the business write and the
outbox-row insert are in the same SQL transaction**. The business code
(elsewhere in the application, not in this processor) looks like:

```go
tx, _ := db.Begin(ctx)
defer tx.Rollback(ctx)

_, _ = tx.Exec(ctx, "UPDATE users SET ... WHERE id = $1", userID)
_, _ = tx.Exec(ctx,
    "INSERT INTO outbox_messages (aggregate_id, topic, payload) VALUES ($1, $2, $3)",
    userID, "user.updated", payload,
)

return tx.Commit(ctx)
```

Either both rows persist or neither does. This is what makes the outbox
table a **reliable shadow of the committed business state**: every row
in `outbox_messages` corresponds to a real, committed business event.
There is no failure mode where the application publishes a message about
a write that never happened.

The processor's transaction (`SELECT FOR UPDATE … publish … UPDATE SET
status = 'PUBLISHED' … COMMIT`) is a **separate transaction** from the
business write. Its job is to drain the outbox to Kafka. The asymmetric
risk is on the Kafka side: a message that was successfully published but
whose status `UPDATE` failed to commit (Scenario B) leads to a re-publish
on the next poll. That asymmetry is by design — duplicates are recoverable
via consumer dedup; missed publishes are not.

A specific design choice inside `processBatch`: **the Kafka publish loop
runs inside the same transaction as the row claim and the status update**.
The row lock is held for the duration of the publish round-trip. This
costs a few extra milliseconds of lock-hold per batch, but it ensures
that the failure boundary is on Kafka itself (publish succeeded → commit;
publish failed → rollback). The alternative — publish-then-update in a
fresh transaction — sounds safer but is strictly worse: it adds a
"published-but-not-yet-marked" window that the next polling cycle will
re-claim, producing more duplicates for the same crash modes.

---

## 2. Implementation overview

### 2.1 Files

- `migrations/001_outbox_messages.sql` — schema + partial index
- `internal/domain/outbox/message.go` — `Message` value type + status constants
- `internal/application/port/outbox_repository.go` — repository interface
- `internal/application/service/outboxprocessor/processor.go` — `Processor`, `Run`, `processBatch`, cleanup loop
- `internal/infrastructure/persistence/postgres/outbox_repository.go` — pgx-backed implementation
- `internal/infrastructure/messaging/kafka/sync_producer.go` — idempotent `SyncProducer` wrapper
- `internal/infrastructure/config/outbox_config.go` — `OutboxConfig` struct
- Edits: `config.go`, `.env.example`, `wire.go`, `wire_gen.go`, `app.go`, `providers.go`

### 2.2 Schema

```sql
CREATE TABLE outbox_messages (
    id           UUID         PRIMARY KEY DEFAULT gen_random_uuid(),
    aggregate_id TEXT         NOT NULL,
    topic        TEXT         NOT NULL,
    payload      JSONB        NOT NULL,
    headers      JSONB        NOT NULL DEFAULT '{}',
    status       TEXT         NOT NULL DEFAULT 'PENDING'
                              CHECK (status IN ('PENDING', 'PUBLISHED', 'FAILED')),
    attempts     INTEGER      NOT NULL DEFAULT 0,
    last_error   TEXT,
    created_at   TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    published_at TIMESTAMPTZ
);

CREATE INDEX idx_outbox_pending_created_at
    ON outbox_messages (created_at)
    WHERE status = 'PENDING';

CREATE INDEX idx_outbox_published_at
    ON outbox_messages (published_at)
    WHERE status = 'PUBLISHED';
```

The **partial index** is the single most important performance decision.
A full index on `(status, created_at)` works correctly but bloats over
time as PUBLISHED rows accumulate (PUBLISHED dominates the table
within hours of going live). The partial index includes only PENDING
rows — typically a small fraction of total rows — and stays bounded for
the lifetime of the system.

### 2.3 Claim query

```sql
SELECT id, aggregate_id, topic, payload, headers, attempts
FROM outbox_messages
WHERE status = 'PENDING'
ORDER BY created_at
LIMIT $1
FOR UPDATE SKIP LOCKED;
```

`ORDER BY created_at` gives FIFO-ish processing within each batch (oldest
rows first), which is what downstream consumers expect. The partial index
makes this scan O(log n) over the PENDING set.

### 2.4 Transaction scope

```
BEGIN
  → SELECT … FOR UPDATE SKIP LOCKED LIMIT $1   (claim batch)
  → loop:
      publish message[i] to Kafka              (waits for broker ack)
      collect published_id or failed_id
  → UPDATE … SET status = 'PUBLISHED', published_at = NOW()
                  WHERE id = ANY($1::uuid[])
  → UPDATE … SET attempts = attempts + 1,
                  status = CASE WHEN attempts + 1 >= $maxAttempts
                                 THEN 'FAILED' ELSE 'PENDING' END
                  WHERE id = ANY($1::uuid[])
COMMIT
```

One transaction per batch. The Kafka publishes run inside the transaction
so the lock-hold covers the publish, ensuring rollback returns the rows
to PENDING on failure.

### 2.5 Kafka producer settings

Required for outbox safety:

| Setting | Value | Why |
|---|---|---|
| `Producer.Idempotent` | `true` | Broker-side dedup by (producer-id, seq) within one session. |
| `Producer.RequiredAcks` | `WaitForAll` (`acks=all`) | Message durable on all ISR replicas before broker acks. |
| `Net.MaxOpenRequests` | `1` | Required by Sarama when `Idempotent=true`; preserves per-partition ordering. |
| `Producer.Return.Successes` | `true` | Required by SyncProducer — we need per-message confirmation. |
| `Producer.Return.Errors` | `true` | Per-message error visibility. |
| `Producer.Retry.Max` | `10` (or more) | Producer-side retries are cheap and idempotent. |
| `Producer.Compression` | `Snappy` (or LZ4) | Cuts network/disk on the broker side. |

The existing async producer in this codebase has `Return.Successes = false`
because it's used for fire-and-forget publishing. The outbox processor
needs a **separate `SyncProducer` instance** with `Return.Successes = true`.
Both producers share the same Sarama config baseline (`buildConfig(cfg)`)
plus the one override.

### 2.6 Partition key and dedup header

The Kafka message key is the row's `aggregate_id`. This guarantees:

- All events for the same entity land on the same partition.
- They are consumed in produce order.
- Different entities spread across partitions for parallelism.

The outbox row's `id` is included as a Kafka header `x-outbox-id`. Downstream
consumers use this for the consumer-side dedup that closes the at-least-once
gap (Scenario B above).

### 2.7 Cleanup

A second worker loop on a slow cadence (default 5 minutes) deletes
PUBLISHED rows older than the retention window (default 7 days):

```sql
DELETE FROM outbox_messages
WHERE id IN (
    SELECT id FROM outbox_messages
    WHERE status = 'PUBLISHED'
      AND published_at < NOW() - INTERVAL '7 days'
    LIMIT $1
);
```

The inner `LIMIT` avoids one giant DELETE that would take a long
transaction and lock-thrash the table. At very high scale, replace this
with table partitioning by `created_at` range — `DROP PARTITION` is
instantaneous and eliminates VACUUM pressure entirely.

---

## 3. Operational tuning

### 3.1 Polling interval (`OUTBOX_POLL_INTERVAL`)

- **Default 1s.** Balances message latency against DB load.
- **Lower (250–500ms)** for low-latency requirements with DB headroom.
- **Higher (5–10s)** for bursty workloads or large tables where you
  want to coalesce work into fewer, larger batches.

The processor **tight-loops** when a batch was full (drained the backlog
quickly without waiting for the next tick). The poll interval only
gates the *empty-queue* case.

### 3.2 Batch size (`OUTBOX_BATCH_SIZE`)

- **Default 100.** One transaction per 100 rows.
- **Lower (10–50)** under heavy concurrency: shorter per-tx lock-hold,
  more even fan-out across pods.
- **Higher (500–1000)** when raw throughput dominates and per-message
  latency is less important.

### 3.3 Worker count per instance (`OUTBOX_WORKER_COUNT`)

- **Default 4.** Each worker is an independent polling loop within a pod.
- Total concurrent claimers across the cluster = N pods × W workers.
- Stay under ~50–100 total claimers on a reasonably-sized Postgres.
- More workers per instance = better single-pod throughput; more pods =
  better resilience to single-pod failure. Tune per workload.

### 3.4 Publish timeout (`OUTBOX_PUBLISH_TIMEOUT`)

- **Default 10s.** Caps the lock-hold time for a stuck Kafka publish.
- Match to your Kafka cluster's typical p99 publish latency × ~3.
- On timeout, the batch's transaction rolls back; rows return to PENDING;
  next polling cycle picks them up.

### 3.5 Shutdown timeout (`OUTBOX_SHUTDOWN_TIMEOUT`)

- **Default 30s.** Must be ≥ Kubernetes' `terminationGracePeriodSeconds`.
- The processor finishes the current batch before exiting; this caps
  how long the application is willing to wait.

### 3.6 Max attempts (`OUTBOX_MAX_ATTEMPTS`)

- **Default 10.** After N failed publish attempts (counted across all
  retries by all pods), the row is marked `FAILED`.
- FAILED rows are excluded from the polling query. They sit in the table
  until an operator either re-queues them (`UPDATE ... SET status =
  'PENDING'`) or routes them to a dead-letter topic.
- A future DLQ phase will replace FAILED-and-leave with publish-to-DLQ
  + delete-row.

### 3.7 Cleanup cadence and retention

- **Default 5-minute cadence, 7-day retention.** PUBLISHED rows older
  than 7 days are deleted in batches of 1000.
- Increase retention if you need a longer audit window; the partial index
  on PENDING is unaffected by PUBLISHED row count.
- For multi-million-row-per-day systems, switch to range partitioning by
  `created_at` and drop old partitions instead.

### 3.8 Postgres pool sizing

- `POSTGRES_MAX_CONNS` ≥ `OUTBOX_WORKER_COUNT + 2` (workers + cleanup +
  health-check buffer) per pod.
- Across the cluster: N pods × pool size must stay within
  `max_connections` minus headroom for other services. Use PgBouncer if
  the total approaches the server limit.

### 3.9 Postgres TCP keepalive tuning (for fast crash recovery)

The default `tcp_keepalives_idle = 7200` (2 hours) is far too long for
outbox crash recovery. Tune on the Postgres server:

```
tcp_keepalives_idle = 60      # seconds
tcp_keepalives_interval = 10
tcp_keepalives_count = 3
```

With these settings, a pod that dies without closing its TCP connection
cleanly has its row locks released within ~90 seconds (60 + 3 × 10).
With clean shutdown (TCP FIN), locks release immediately.

### 3.10 Zero-downtime deployments

The horizontal-scaling design makes rolling updates trivial:

1. Kubernetes starts a new pod.
2. The new pod's processor begins claiming rows immediately (no leader
   handoff, no warm-up).
3. The old pod receives `SIGTERM`, finishes its in-flight batch within
   `OUTBOX_SHUTDOWN_TIMEOUT`, exits cleanly.
4. Net throughput on the message stream is uninterrupted.

Compare to a leader-elected design, where rolling the leader pod
triggers a re-election (typically 5–30s) during which **no work is
done**. With `SKIP LOCKED`, the work continues across the rollout —
the new pod just becomes another claimer.

---

## 4. Failure-mode matrix (summary)

| Failure | Outcome | Recovery path |
|---|---|---|
| Pod dies BEFORE Kafka publish | Tx rollback on TCP close; rows return to PENDING. | Next polling cycle claims them. **No duplicates, no loss.** |
| Pod dies AFTER publish, BEFORE commit | Kafka has message; row stays PENDING; re-published. | Producer idempotence + consumer dedup. **At-least-once → effectively-once.** |
| Pod dies AFTER commit | Work is done. | No action needed. |
| Kafka unreachable during publish | `SendMessage` errors after retries; batch transaction rolls back. | Rows return to PENDING; next cycle retries. |
| Database unreachable | All workers error on `BeginTx`; nothing claimed. | Workers retry on next tick once DB returns. |
| `attempts >= MaxAttempts` | Row marked FAILED; excluded from polling. | Operator inspection or future DLQ phase. |
| `SIGTERM` during batch | Current batch finishes; new claims stop; pod exits. | Replacement pod or remaining replicas continue. |
| `SIGTERM` exceeds shutdown timeout | Publish context cancels; rows return to PENDING. | Same as "pod dies BEFORE Kafka publish". |

**The system is at-least-once. Effectively-once requires consumer-side
deduplication.** This is non-negotiable for the outbox pattern.
