package postgres

import (
	"context"
	"errors"
	"fmt"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/matfa/api-gateway-websocket/internal/application/port"
	"github.com/matfa/api-gateway-websocket/internal/domain/outbox"
)

// OutboxRepository is the pgx-backed implementation of
// port.OutboxRepository. Stateless; thread-safe via the pgxpool.
type OutboxRepository struct {
	pool *pgxpool.Pool
}

// NewOutboxRepository wraps the existing pgxpool. The pool comes
// from the Phase 5 Postgres adapter; this repository is the first
// real consumer of it.
func NewOutboxRepository(p *Pool) *OutboxRepository {
	return &OutboxRepository{pool: p.Pool()}
}

// claimSQL is the canonical FOR UPDATE SKIP LOCKED claim query.
// The partial index on (created_at) WHERE status = 'PENDING' makes
// this O(log n) over only the unprocessed backlog.
const claimSQL = `SELECT id, aggregate_id, topic, payload, attempts
FROM outbox_messages
WHERE status = 'PENDING'
ORDER BY created_at
LIMIT $1
FOR UPDATE SKIP LOCKED`

// insertSQL is the producer-side write. Status is hard-coded to
// 'PENDING' so callers cannot insert non-pending rows that would
// either bypass the processor's claim filter ('PUBLISHED') or
// permanently sit in the failure pool ('FAILED'). created_at uses
// NOW() so claim-ordering is set by the database clock, not by
// caller drift.
const insertSQL = `INSERT INTO outbox_messages (id, aggregate_id, topic, payload, status, created_at)
VALUES ($1, $2, $3, $4::jsonb, 'PENDING', NOW())`

const markPublishedSQL = `UPDATE outbox_messages
SET status = 'PUBLISHED', published_at = NOW()
WHERE id = ANY($1::uuid[])`

const markFailedSQL = `UPDATE outbox_messages
SET attempts = attempts + 1,
    status = CASE WHEN attempts + 1 >= $2 THEN 'FAILED' ELSE 'PENDING' END,
    last_error = $3
WHERE id = ANY($1::uuid[])`

// cleanupSQL deletes up to $2 PUBLISHED rows whose published_at is
// older than NOW() - ($1 * interval '1 second'). The inner subquery
// bounds the delete via LIMIT so the transaction stays short — a
// raw "DELETE WHERE …" without LIMIT against a multi-million-row
// table would hold long locks and write a huge WAL record.
const cleanupSQL = `DELETE FROM outbox_messages
WHERE id IN (
    SELECT id FROM outbox_messages
    WHERE status = 'PUBLISHED'
      AND published_at < NOW() - ($1::int * INTERVAL '1 second')
    LIMIT $2
    FOR UPDATE SKIP LOCKED
)`

// Begin opens a new transaction at READ COMMITTED isolation. The
// processor's batch lives inside this transaction so row locks
// from Claim are held until Commit.
func (r *OutboxRepository) Begin(ctx context.Context) (port.OutboxTx, error) {
	tx, err := r.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return nil, fmt.Errorf("postgres: begin outbox tx: %w", err)
	}
	return &outboxTx{tx: tx}, nil
}

// Save implements the producer-side write. Single-statement INSERT
// against the pool's auto-commit connection — no surrounding
// transaction at this layer. The caller (typically a request
// handler) treats persistence as the durability barrier: if Save
// errors, the handler aborts before any realtime emit, and the
// caller surfaces INTERNAL_SERVER_ERROR.
//
// Status is set inside the SQL ('PENDING') so the caller cannot
// produce non-pending rows. The outbox row's id is caller-supplied
// (a fresh UUIDv7 separate from the message's aggregate id) so a
// retry path that re-publishes the same message (same aggregate_id)
// produces a distinct row, and consumer-side dedup-by-aggregate_id
// catches the duplicate.
func (r *OutboxRepository) Save(ctx context.Context, msg outbox.Message) error {
	if _, err := r.pool.Exec(ctx, insertSQL,
		msg.ID,
		msg.AggregateID,
		msg.Topic,
		msg.Payload,
	); err != nil {
		return fmt.Errorf("postgres: outbox save: %w", err)
	}
	return nil
}

// DeletePublishedOlderThan implements the cleanup-loop side of the
// port. The pgxpool gives us a one-shot connection — no explicit
// transaction wrapper needed; the DELETE itself runs in an
// auto-commit transaction.
func (r *OutboxRepository) DeletePublishedOlderThan(
	ctx context.Context,
	retentionSeconds int,
	limit int,
) (int64, error) {
	tag, err := r.pool.Exec(ctx, cleanupSQL, retentionSeconds, limit)
	if err != nil {
		return 0, fmt.Errorf("postgres: outbox cleanup: %w", err)
	}
	return tag.RowsAffected(), nil
}

// outboxTx wraps a pgx.Tx with the port's locked-during-batch
// semantics.
type outboxTx struct {
	tx        pgx.Tx
	committed bool
}

// Claim runs the FOR UPDATE SKIP LOCKED query inside the transaction.
// Each returned row has a row-level exclusive lock that lives until
// this transaction commits or rolls back.
func (t *outboxTx) Claim(ctx context.Context, limit int) ([]outbox.Message, error) {
	rows, err := t.tx.Query(ctx, claimSQL, limit)
	if err != nil {
		return nil, fmt.Errorf("postgres: claim: %w", err)
	}
	defer rows.Close()

	// We don't know the upper bound on len(out) precisely — limit
	// is the cap but SKIP LOCKED can return fewer. Pre-size to
	// limit anyway: at worst we waste a small slice header on
	// short batches.
	out := make([]outbox.Message, 0, limit)
	for rows.Next() {
		var m outbox.Message
		if err := rows.Scan(
			&m.ID,
			&m.AggregateID,
			&m.Topic,
			&m.Payload,
			&m.Attempts,
		); err != nil {
			return nil, fmt.Errorf("postgres: claim scan: %w", err)
		}
		out = append(out, m)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("postgres: claim rows: %w", err)
	}
	return out, nil
}

// MarkPublished sets status='PUBLISHED' for every row whose id is
// in ids. Empty ids is a no-op.
func (t *outboxTx) MarkPublished(ctx context.Context, ids []uuid.UUID) error {
	if len(ids) == 0 {
		return nil
	}
	if _, err := t.tx.Exec(ctx, markPublishedSQL, ids); err != nil {
		return fmt.Errorf("postgres: mark published: %w", err)
	}
	return nil
}

// MarkFailed increments attempts; transitions to FAILED when
// attempts crosses maxAttempts. Empty ids is a no-op.
func (t *outboxTx) MarkFailed(ctx context.Context, ids []uuid.UUID, maxAttempts int, lastError string) error {
	if len(ids) == 0 {
		return nil
	}
	if _, err := t.tx.Exec(ctx, markFailedSQL, ids, maxAttempts, lastError); err != nil {
		return fmt.Errorf("postgres: mark failed: %w", err)
	}
	return nil
}

// Commit finalises the transaction. After Commit returns, the row
// locks are released and the status updates are durable.
func (t *outboxTx) Commit(ctx context.Context) error {
	if t.committed {
		return nil
	}
	if err := t.tx.Commit(ctx); err != nil {
		return fmt.Errorf("postgres: commit outbox tx: %w", err)
	}
	t.committed = true
	return nil
}

// Rollback aborts the transaction. Safe to call after a successful
// Commit — pgx.Tx.Rollback returns ErrTxClosed in that case which
// we suppress so the deferred-rollback idiom works cleanly.
func (t *outboxTx) Rollback(ctx context.Context) error {
	if t.committed {
		return nil
	}
	if err := t.tx.Rollback(ctx); err != nil {
		if errors.Is(err, pgx.ErrTxClosed) {
			return nil
		}
		return fmt.Errorf("postgres: rollback outbox tx: %w", err)
	}
	return nil
}
