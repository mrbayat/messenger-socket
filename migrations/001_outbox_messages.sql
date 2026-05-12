-- 001_outbox_messages.sql
--
-- Transactional outbox table. Producers (business code) INSERT a row
-- in the same transaction as the business write; the outbox processor
-- consumes PENDING rows and publishes them to Kafka with at-least-once
-- semantics. See docs/outbox-processor.md for the full architecture.
--
-- Apply with:
--   psql "$POSTGRES_DSN" -f migrations/001_outbox_messages.sql
--
-- gen_random_uuid() requires pgcrypto on older Postgres. Postgres 13+
-- bundles it; if your cluster predates that, run:
--   CREATE EXTENSION IF NOT EXISTS pgcrypto;
-- before this script.

BEGIN;

CREATE TABLE IF NOT EXISTS outbox_messages (
    id           UUID         PRIMARY KEY DEFAULT gen_random_uuid(),
    aggregate_id TEXT         NOT NULL,                              -- Kafka partition key
    topic        TEXT         NOT NULL,
    payload      JSONB        NOT NULL,
    headers      JSONB        NOT NULL DEFAULT '{}'::jsonb,
    status       TEXT         NOT NULL DEFAULT 'PENDING'
                              CHECK (status IN ('PENDING', 'PUBLISHED', 'FAILED')),
    attempts     INTEGER      NOT NULL DEFAULT 0,
    last_error   TEXT,
    created_at   TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    published_at TIMESTAMPTZ
);

-- Partial index covering ONLY claimable rows. The partial WHERE clause
-- keeps the index small forever — PUBLISHED rows dominate the table
-- over time but never enter this index. This is the single most
-- important performance decision for the claim path:
--
--   SELECT … WHERE status = 'PENDING' ORDER BY created_at
--     LIMIT $1 FOR UPDATE SKIP LOCKED;
--
-- becomes an O(log n) lookup over only the unprocessed backlog.
CREATE INDEX IF NOT EXISTS idx_outbox_pending_created_at
    ON outbox_messages (created_at)
    WHERE status = 'PENDING';

-- Index used by the cleanup job ("DELETE WHERE status = 'PUBLISHED'
-- AND published_at < cutoff"). Partial on the PUBLISHED status so it
-- stays bounded to the retention-window worth of rows.
CREATE INDEX IF NOT EXISTS idx_outbox_published_at
    ON outbox_messages (published_at)
    WHERE status = 'PUBLISHED';

COMMIT;
