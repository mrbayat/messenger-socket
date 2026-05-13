package port

import (
	"context"

	"github.com/google/uuid"

	"github.com/matfa/api-gateway-websocket/internal/domain/outbox"
)

// OutboxPublisher is the application-side abstraction over the
// outbox-specific Kafka publish path. Distinct from EventPublisher
// (the existing AsyncProducer wrapper) because the outbox processor
// needs synchronous publish-confirms — it must know that the broker
// acknowledged each message before the surrounding SQL transaction
// commits. The infrastructure implementation is a SyncProducer
// with Sarama Idempotent=true / RequiredAcks=WaitForAll /
// Return.Successes=true.
type OutboxPublisher interface {
	// Publish sends one message to Kafka and blocks until the
	// broker has acknowledged it (acks=all). Returns nil on
	// success; non-nil on any transport error, broker error, or
	// context cancellation. The processor uses the returned error
	// to decide PUBLISHED vs increment-attempts-and-keep-PENDING.
	Publish(ctx context.Context, msg outbox.Message) error
}

// OutboxRepository is the application-side abstraction over the
// outbox_messages table. The processor depends on this interface;
// the pgx-backed implementation lives in the infrastructure layer.
//
// The interface deliberately leaks the concept of a "transaction"
// via Claim/MarkPublished/MarkFailed all taking an OutboxTx — that
// is necessary because the row lock acquired by Claim MUST be held
// until the status update commits. Hiding the transaction object
// would force the implementation to either return rows without
// locks (defeating the entire pattern) or open its own transaction
// per call (defeating batch semantics).
type OutboxRepository interface {
	// Begin starts a new repository transaction. The returned
	// OutboxTx is read-write and at the database's default
	// isolation level (READ COMMITTED for Postgres).
	Begin(ctx context.Context) (OutboxTx, error)

	// DeletePublishedOlderThan deletes up to limit PUBLISHED rows
	// whose published_at is older than the threshold. Used by the
	// cleanup goroutine on a slow cadence. Bounded by limit so the
	// per-call transaction stays short and doesn't hold long locks.
	DeletePublishedOlderThan(ctx context.Context, retentionSeconds int, limit int) (int64, error)

	// Save inserts a single PENDING outbox row. Producers call this
	// from request-handling paths (e.g., DIRECT_MESSAGE_SEND) so the
	// row is durable before realtime side-effects fire. The
	// implementation MUST set status='PENDING' itself — callers
	// don't supply a status, can't accidentally insert non-pending
	// rows, and can't bypass the processor's claim filter.
	//
	// Single-statement insert; no transaction wrapping at this
	// layer. Future phases that bundle the outbox write with a
	// per-handler business write (e.g., a permanent `messages`
	// table) can grow the interface with a tx-accepting variant.
	Save(ctx context.Context, msg outbox.Message) error
}

// OutboxTx is one repository transaction. The contract: Claim
// acquires row-level locks; MarkPublished / MarkFailed update those
// rows; Commit releases the locks. If Rollback or context
// cancellation tears the transaction down, the row locks release
// automatically and the rows return to the PENDING pool — the
// crash-recovery story documented in docs/outbox-processor.md
// section 1.5.
type OutboxTx interface {
	// Claim runs the canonical claim query — SELECT ... FOR UPDATE
	// SKIP LOCKED LIMIT $1. Returns up to limit PENDING rows; if
	// the table has fewer claimable rows (or all of them are
	// locked by sibling pollers), returns a shorter slice. A
	// non-nil empty slice with nil error indicates "no work to do
	// this cycle".
	Claim(ctx context.Context, limit int) ([]outbox.Message, error)

	// MarkPublished sets status='PUBLISHED' and published_at=NOW()
	// for every row whose id is in ids. Single round-trip; no
	// per-id loop.
	MarkPublished(ctx context.Context, ids []uuid.UUID) error

	// MarkFailed increments attempts; if attempts crosses the
	// maxAttempts threshold the row transitions to status='FAILED'
	// and stops being polled. Otherwise it stays PENDING and the
	// next polling cycle will re-claim it. lastError is recorded
	// for diagnostics.
	MarkFailed(ctx context.Context, ids []uuid.UUID, maxAttempts int, lastError string) error

	// Commit finalises the transaction — releases locks, persists
	// the status updates.
	Commit(ctx context.Context) error

	// Rollback aborts the transaction — releases locks, discards
	// the status updates. Safe to call after Commit (no-op).
	// Implementations MUST guarantee Rollback is safe in a deferred
	// statement so the standard `defer tx.Rollback(ctx)` idiom
	// works.
	Rollback(ctx context.Context) error
}
