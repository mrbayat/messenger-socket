// Package outboxprocessor is the application-layer service that
// drains the transactional outbox to Kafka. Multi-instance, horizontally
// scalable. Coordination is delegated entirely to PostgreSQL via
// FOR UPDATE SKIP LOCKED — no Redis locks, no leader election, no
// singleton workers. See docs/outbox-processor.md for the full
// architecture.
//
// Onion: depends only on application ports (OutboxRepository,
// OutboxPublisher) and domain types (outbox.Message). The
// pgxpool, Sarama, and uuid packages live behind their respective
// ports and never cross this boundary.
package outboxprocessor

import (
	"context"
	"errors"
	"fmt"
	"os"
	"sync"
	"time"

	"github.com/google/uuid"
	"golang.org/x/sync/errgroup"

	"socket-gateway-service/internal/application/port"
)

// Config is the runtime tunable surface. Defaults are encoded in
// the constructor so callers can pass a zero value and get
// sensible behaviour, but production deployments should set every
// field explicitly via env vars (OUTBOX_*).
type Config struct {
	// BatchSize bounds the rows claimed per transaction. Default 100.
	BatchSize int

	// PollInterval is the empty-queue back-off. When a batch comes
	// up empty, the worker waits this long before polling again.
	// When a batch is full, the worker tight-loops immediately
	// (drains the backlog). Default 1s.
	PollInterval time.Duration

	// WorkerCount is the number of independent polling goroutines
	// per pod. N pods × W workers = total parallel claimers across
	// the cluster. Default 4.
	WorkerCount int

	// PublishTimeout caps the lock-hold time during a stuck Kafka
	// publish. The whole batch's publish phase runs under one
	// timeout context — on expiry, the transaction rolls back and
	// the rows return to PENDING. Default 10s.
	PublishTimeout time.Duration

	// MaxAttempts is the per-row publish attempt budget. After N
	// failed publish attempts (across all retries by all pods), the
	// row transitions to FAILED and is excluded from polling.
	// Default 10.
	MaxAttempts int

	// CleanupInterval gates how often the cleanup goroutine deletes
	// old PUBLISHED rows. Set to 0 to disable the cleanup loop
	// (useful in environments where retention is managed
	// externally, e.g., via partition drops). Default 5m.
	CleanupInterval time.Duration

	// CleanupRetention is the age after which PUBLISHED rows are
	// eligible for deletion. Default 7 * 24h.
	CleanupRetention time.Duration

	// CleanupBatchSize bounds the per-cleanup-iteration delete
	// count. Keeps the cleanup transaction short and avoids long
	// table-level locks. Default 1000.
	CleanupBatchSize int
}

// Processor drains the outbox to Kafka. Stateless across batches;
// safe to run multiple instances of this struct concurrently both
// inside one process (via WorkerCount) and across pods (via the
// SKIP LOCKED coordination).
type Processor struct {
	repo      port.OutboxRepository
	publisher port.OutboxPublisher
	cfg       Config
}

// NewProcessor wires the processor. Zero-value fields on cfg are
// filled with the documented defaults.
func NewProcessor(repo port.OutboxRepository, publisher port.OutboxPublisher, cfg Config) *Processor {
	cfg = applyDefaults(cfg)
	return &Processor{
		repo:      repo,
		publisher: publisher,
		cfg:       cfg,
	}
}

func applyDefaults(c Config) Config {
	if c.BatchSize <= 0 {
		c.BatchSize = 100
	}
	if c.PollInterval <= 0 {
		c.PollInterval = 1 * time.Second
	}
	if c.WorkerCount <= 0 {
		c.WorkerCount = 4
	}
	if c.PublishTimeout <= 0 {
		c.PublishTimeout = 10 * time.Second
	}
	if c.MaxAttempts <= 0 {
		c.MaxAttempts = 10
	}
	if c.CleanupInterval < 0 {
		c.CleanupInterval = 0
	} else if c.CleanupInterval == 0 {
		c.CleanupInterval = 5 * time.Minute
	}
	if c.CleanupRetention <= 0 {
		c.CleanupRetention = 7 * 24 * time.Hour
	}
	if c.CleanupBatchSize <= 0 {
		c.CleanupBatchSize = 1000
	}
	return c
}

// Run spawns WorkerCount worker goroutines and (optionally) the
// cleanup goroutine, then blocks until ctx is cancelled. Returns
// when every goroutine has exited cleanly.
//
// Each worker independently claims and processes batches via SKIP
// LOCKED — no cross-worker coordination is needed because the
// database provides it. The errgroup is here to coordinate
// shutdown, not the steady-state work.
func (p *Processor) Run(ctx context.Context) error {
	g, gctx := errgroup.WithContext(ctx)

	var wg sync.WaitGroup
	wg.Add(p.cfg.WorkerCount)
	for i := 0; i < p.cfg.WorkerCount; i++ {
		g.Go(func() error {
			defer wg.Done()
			p.workerLoop(gctx)
			return nil
		})
	}

	if p.cfg.CleanupInterval > 0 {
		g.Go(func() error {
			p.cleanupLoop(gctx)
			return nil
		})
	}

	// Block until ctx cancels. Workers exit via <-gctx.Done().
	<-gctx.Done()
	wg.Wait()
	return nil
}

// workerLoop is the per-worker polling loop. On every tick, drain
// what we can. On a full batch, tight-loop without waiting for the
// next tick — the backlog might be deep and SKIP LOCKED ensures we
// don't contend with sibling workers.
func (p *Processor) workerLoop(ctx context.Context) {
	ticker := time.NewTicker(p.cfg.PollInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			// Drain loop. Keeps pulling batches while each batch
			// comes up full; bails out the moment the backlog
			// runs short. Honors ctx between batches so SIGTERM
			// shutdown is responsive.
			for {
				if ctx.Err() != nil {
					return
				}
				n, err := p.processBatch(ctx)
				if err != nil {
					// TODO(observability): log error + increment a
					// failure metric. We intentionally do NOT panic
					// or exit the worker — the next tick retries.
					fmt.Fprintf(os.Stderr, "outbox: process batch: %v\n", err)
					break
				}
				if n < p.cfg.BatchSize {
					break
				}
			}
		}
	}
}

// processBatch is the single critical section. One transaction
// spans: claim rows under FOR UPDATE SKIP LOCKED → publish each to
// Kafka → mark PUBLISHED or FAILED → commit. The row lock is held
// for the duration of the Kafka publish phase — that is the
// tradeoff documented in docs/outbox-processor.md section 1.8 (it
// guarantees "publish must succeed before status flips").
//
// Returns the count of messages handled (PUBLISHED + FAILED) so
// the worker loop can decide whether to tight-loop.
func (p *Processor) processBatch(ctx context.Context) (int, error) {
	tx, err := p.repo.Begin(ctx)
	if err != nil {
		return 0, fmt.Errorf("outbox: begin tx: %w", err)
	}
	// Safe in a defer even after a successful Commit — implementations
	// MUST make Rollback a no-op post-commit.
	defer func() { _ = tx.Rollback(ctx) }()

	msgs, err := tx.Claim(ctx, p.cfg.BatchSize)
	if err != nil {
		return 0, fmt.Errorf("outbox: claim: %w", err)
	}
	if len(msgs) == 0 {
		return 0, nil
	}

	// One timeout for the whole publish phase. On expiry the
	// transaction rolls back via the defer and rows return to
	// PENDING for the next pod to pick up.
	publishCtx, cancel := context.WithTimeout(ctx, p.cfg.PublishTimeout)
	defer cancel()

	publishedIDs := make([]uuid.UUID, 0, len(msgs))
	failedIDs := make([]uuid.UUID, 0)
	var lastErr string

	for i := range msgs {
		// Topic comes from the outbox row itself — set by whichever
		// handler wrote the row. Today: "direct-messages" (from
		// DIRECT_MESSAGE_SEND) and "direct-message-acks" (from the
		// DELIVERED + SEEN ack handlers). The processor is
		// topic-agnostic; adding a new topic = the producing handler
		// writes a row with its topic value, no processor change.
		//
		// TODO(observability): histogram(publish_latency, topic,
		// status); counter(publish_attempts_total, topic);
		// counter(publish_success_total, topic) /
		// publish_failure_total. Per-topic labels expose
		// direct-messages vs direct-message-acks rates separately
		// without changing this code.
		if err := p.publisher.Publish(publishCtx, msgs[i]); err != nil {
			// TODO(observability): structured log at WARN with
			// {topic, aggregate_id, outbox_id, attempts, err}. The
			// stderr line below is the placeholder until the
			// logging phase lands.
			//
			// TODO(dead-letter): once attempts crosses MaxAttempts
			// (the row transitions to FAILED below), persist the
			// row to outbox_messages_dlq (or a kafka outbox-dlq
			// topic) so operators can inspect / re-queue without
			// scanning the live outbox table. Cross-topic concern
			// — design once, applies uniformly to every topic.
			fmt.Fprintf(os.Stderr,
				"outbox: publish failed: topic=%s aggregate=%s outbox_id=%s err=%v\n",
				msgs[i].Topic, msgs[i].AggregateID, msgs[i].ID, err,
			)
			failedIDs = append(failedIDs, msgs[i].ID)
			lastErr = err.Error()
			continue
		}
		// TODO(observability): structured log at DEBUG with
		// {topic, aggregate_id, outbox_id} — enables tracing one
		// specific message (direct-messages OR direct-message-acks)
		// through to the broker without a separate request id.
		publishedIDs = append(publishedIDs, msgs[i].ID)
	}

	if len(publishedIDs) > 0 {
		if err := tx.MarkPublished(ctx, publishedIDs); err != nil {
			return 0, fmt.Errorf("outbox: mark published: %w", err)
		}
	}
	if len(failedIDs) > 0 {
		// TODO(poison): rows that transition from PENDING into
		// status=FAILED here have exhausted retries. Today they stay
		// in outbox_messages indefinitely so operators can inspect;
		// at scale, move them to a quarantine table
		// (outbox_messages_poison) so the live table stays clean.
		// Cross-topic concern — uniform across direct-messages and
		// direct-message-acks; design the quarantine pattern once.
		if err := tx.MarkFailed(ctx, failedIDs, p.cfg.MaxAttempts, lastErr); err != nil {
			return 0, fmt.Errorf("outbox: mark failed: %w", err)
		}
	}

	if err := tx.Commit(ctx); err != nil {
		return 0, fmt.Errorf("outbox: commit: %w", err)
	}
	return len(msgs), nil
}

// cleanupLoop deletes old PUBLISHED rows on a slow cadence. Tiny
// per-tick work — bounded LIMIT prevents one giant DELETE from
// holding long locks.
func (p *Processor) cleanupLoop(ctx context.Context) {
	ticker := time.NewTicker(p.cfg.CleanupInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			retentionSeconds := int(p.cfg.CleanupRetention.Seconds())
			n, err := p.repo.DeletePublishedOlderThan(ctx, retentionSeconds, p.cfg.CleanupBatchSize)
			if err != nil {
				// Cleanup is best-effort. Don't crash the
				// processor on cleanup errors; the next tick will
				// retry. Real visibility lands when observability
				// wires up.
				if !errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded) {
					// TODO(observability): log + metric.
					fmt.Fprintf(os.Stderr, "outbox: cleanup: %v\n", err)
				}
				continue
			}
			_ = n // TODO(observability): emit "cleaned N rows" gauge.
		}
	}
}
