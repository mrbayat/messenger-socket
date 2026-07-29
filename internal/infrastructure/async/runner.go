// Package async hosts the bounded worker pool that executes
// fire-and-forget tasks the application layer hands off via the
// AsyncRunner port. One pool serves the whole process; per-task
// concurrency, queue depth, and timeouts are configured via
// AsyncRunnerConfig.
package async

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/matfagroup/otelkit/logkit"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/trace"

	"socket-gateway-service/internal/infrastructure/config"
)

// Runner is a bounded worker pool implementing port.AsyncRunner.
//
// Design:
//   - Workers are pre-spawned at New time so per-task work is just a
//     channel send (no goroutine.go cost on the hot path).
//   - The queue is a buffered channel sized by config; Run uses a
//     non-blocking select so a backed-up pool drops the task rather
//     than stalling the caller (the WebSocket goroutine).
//   - Each task runs with a fresh context derived from the pool's
//     long-lived appCtx and bounded by TaskTimeout — independent of
//     any caller context that may already be done.
//   - Close drains the queue best-effort within ShutdownGrace, then
//     cancels appCtx and signals workers to exit. The cancel
//     propagates into in-flight tasks so they unwind cleanly.
type Runner struct {
	queue       chan func(context.Context)
	stop        chan struct{}
	taskTimeout time.Duration
	grace       time.Duration

	appCtx context.Context
	cancel context.CancelFunc

	wg        sync.WaitGroup
	closeOnce sync.Once
	accepting atomic.Bool
}

// New constructs the pool from cfg. The returned cleanup is the same
// idempotent Close hook used by Wire's deferred-cleanup chain and main's
// shutdown path.
func New(cfg config.AsyncRunnerConfig) (*Runner, func(), error) {
	if cfg.Workers <= 0 || cfg.QueueSize <= 0 {
		return nil, nil, errors.New("async runner: invalid pool sizing")
	}
	appCtx, cancel := context.WithCancel(context.Background())
	r := &Runner{
		queue:       make(chan func(context.Context), cfg.QueueSize),
		stop:        make(chan struct{}),
		taskTimeout: cfg.TaskTimeout,
		grace:       cfg.ShutdownGrace,
		appCtx:      appCtx,
		cancel:      cancel,
	}
	r.accepting.Store(true)
	for i := 0; i < cfg.Workers; i++ {
		r.wg.Add(1)
		go r.worker()
	}
	return r, func() { _ = r.Close() }, nil
}

// Run schedules fn for execution on a worker. Non-blocking: if the
// queue is saturated or the runner is shutting down, the task is
// dropped silently (fire-and-forget contract).
func (r *Runner) Run(fn func(ctx context.Context)) {
	if fn == nil || !r.accepting.Load() {
		return
	}
	select {
	case r.queue <- fn:
	default:
		// queue full — drop. The next heartbeat / event recovers state.
	}
}

func (r *Runner) worker() {
	defer r.wg.Done()
	for {
		select {
		case <-r.stop:
			return
		case fn := <-r.queue:
			r.exec(fn)
		}
	}
}

// exec runs one task with a fresh, bounded context. App-level shutdown
// cancels appCtx and the in-flight task observes ctx.Done immediately.
//
// Panic-safe: a recover() wraps each invocation so a panic in one
// task does not terminate the worker goroutine (which would
// permanently shrink the pool — workers are pre-spawned at New
// time and never replaced). The recovered panic is written to
// stderr until the structured-logging phase replaces it; the next
// scheduled task continues to run on the same worker.
func (r *Runner) exec(fn func(context.Context)) {
	if r.appCtx.Err() != nil {
		return
	}
	// Each task gets its own root span so long-lived workers do not
	// create unbounded spans; WithoutCancel keeps baggage/trace
	// linkage without inheriting a cancelled parent deadline.
	ctx, span := otel.Tracer("websocket-gateway/worker").Start(
		context.WithoutCancel(r.appCtx), "worker.async_task",
		trace.WithSpanKind(trace.SpanKindInternal),
	)
	defer span.End()

	ctx, cancel := context.WithTimeout(ctx, r.taskTimeout)
	defer cancel()
	defer func() {
		if rec := recover(); rec != nil {
			slog.ErrorContext(ctx, "async runner: task panic",
				slog.Any("panic", rec),
				logkit.Component("async"),
			)
		}
	}()
	fn(ctx)
}

// Close stops accepting new tasks, lets in-flight + already-queued
// tasks finish within the configured grace, then forcibly cancels.
// Idempotent.
func (r *Runner) Close() error {
	r.closeOnce.Do(func() {
		r.accepting.Store(false)

		// Best-effort drain: wait until the queue empties or grace runs
		// out. Workers continue pulling from queue until we close stop.
		timer := time.NewTimer(r.grace)
		defer timer.Stop()
		ticker := time.NewTicker(10 * time.Millisecond)
		defer ticker.Stop()

	drain:
		for {
			select {
			case <-timer.C:
				// Grace exceeded — cancel app context so any in-flight
				// tasks see ctx.Done and exit promptly.
				r.cancel()
				break drain
			case <-ticker.C:
				if len(r.queue) == 0 {
					break drain
				}
			}
		}

		close(r.stop)
		r.wg.Wait()
		// cancel() is safe to call again here; ensures the appCtx is
		// torn down even on the graceful-drain path.
		r.cancel()
	})
	return nil
}
