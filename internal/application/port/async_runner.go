package port

import "context"

// AsyncRunner schedules fire-and-forget work outside the caller's
// goroutine. The use case sends ACKs synchronously and hands off any
// follow-up work (cross-service gRPC calls, audit writes, ...) here so
// the WebSocket goroutine returns immediately.
//
// Contract:
//   - Run MUST NOT block the caller. Implementations apply backpressure
//     by dropping (fire-and-forget) or queueing — they never block.
//   - The ctx passed to fn is independent of the caller's ctx; it lives
//     for the implementation's per-task budget (typically a config-
//     driven timeout) and is honoured by the implementation, not the
//     caller. This is critical: the caller's context dies with the
//     handler return.
//   - Implementations may run fn on a goroutine, a worker pool, an
//     out-of-process queue, or anywhere else. The use case does not
//     care; this port is the seam that lets retry/queue/observability
//     be added later without touching the use case.
type AsyncRunner interface {
	Run(fn func(ctx context.Context))
}
