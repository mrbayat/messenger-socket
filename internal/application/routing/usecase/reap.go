package usecase

import (
	"context"
	"time"

	"socket-gateway-service/internal/application/routing/port"
	"socket-gateway-service/internal/domain/routing"
)

// DefaultBatchSize is how many sessions one pipelined registry batch carries
// during reap and re-assert.
const DefaultBatchSize = 500

// ReapDeadNodes bulk-invalidates the sessions of nodes whose lease has been
// absent past the grace window. It is safe to run on every node concurrently:
// a per-node reap lock (owned by a random token) deconflicts, every mutation
// is lease+node+epoch fenced, so a slow-but-live node that re-asserts is never
// harmed, and a node is finalized only after a clean, still-owned reap.
type ReapDeadNodes struct {
	leases   port.NodeLeaseStore
	registry port.ConnectionRegistry
	metrics  port.Metrics
	log      port.Logger
	grace    time.Duration
	lockTTL  time.Duration
	batch    int
}

// NewReapDeadNodes wires the use case.
func NewReapDeadNodes(
	leases port.NodeLeaseStore, registry port.ConnectionRegistry, metrics port.Metrics, log port.Logger,
	grace, lockTTL time.Duration,
) *ReapDeadNodes {
	return &ReapDeadNodes{leases, registry, metrics, log, grace, lockTTL, DefaultBatchSize}
}

// Run performs one reap sweep. Returns the number of sessions reaped.
func (uc *ReapDeadNodes) Run(ctx context.Context) (int, error) {
	uc.metrics.IncReapRun()
	candidates, err := uc.leases.CandidateDeadNodes(ctx, uc.grace)
	if err != nil {
		return 0, err
	}
	reaped := 0
	for _, node := range candidates {
		if ctx.Err() != nil {
			break
		}
		reaped += uc.reapNode(ctx, node)
	}
	if reaped > 0 {
		uc.metrics.IncStaleCleanup(reaped)
	}
	return reaped, nil
}

// nodeReap tallies one node's reap.
type nodeReap struct {
	removed, gone, moved, kept, failed int
	leaseAlive                         bool
	lockLost                           bool
	stopped                            string // why processing stopped early; "" if it did not
}

// reapNode reaps one node under its lock and returns the sessions removed.
// The work gets a deadline of 3/4 of the lock TTL; the remaining quarter is
// for finalize/release, which run on a context that survives cancellation
// of ctx so shutdown never leaves this reaper's lock behind.
func (uc *ReapDeadNodes) reapNode(ctx context.Context, node routing.NodeID) int {
	token, got, err := uc.leases.AcquireReapLock(ctx, node, uc.lockTTL)
	if err != nil || !got {
		return 0 // another node is reaping it, or transient error
	}
	runCtx, cancel := context.WithTimeout(ctx, uc.lockTTL*3/4)
	st := uc.reapSessions(runCtx, node, token)
	cancel()

	cleanupCtx, cleanupCancel := context.WithTimeout(context.WithoutCancel(ctx), uc.lockTTL/4)
	defer cleanupCancel()
	kv := []any{"node_id", node.String(), "removed", st.removed, "already_gone", st.gone,
		"moved", st.moved, "kept", st.kept, "failed", st.failed}

	if st.stopped == "" && st.failed == 0 {
		outcome, err := uc.leases.FinalizeReap(cleanupCtx, node, token)
		switch {
		case err != nil:
			uc.log.Warn("routing: reap finalize failed", append(kv, "err", err)...)
		case outcome == port.FinalizeDone:
			uc.log.Info("routing: reaped dead node", kv...)
			return st.removed
		case outcome == port.FinalizeLockLost:
			uc.log.Warn("routing: reap lock lost before finalize; node kept for retry", kv...)
			return st.removed
		default:
			uc.log.Info("routing: dead node not finalized; kept for retry", append(kv, "finalize", int(outcome))...)
		}
	} else {
		uc.log.Warn("routing: reap incomplete; node kept for retry", append(kv, "stopped", st.stopped)...)
	}
	if !st.lockLost {
		if _, err := uc.leases.ReleaseReapLock(cleanupCtx, node, token); err != nil {
			uc.log.Warn("routing: reap lock release failed", "node_id", node.String(), "err", err)
		}
	}
	return st.removed
}

func (uc *ReapDeadNodes) reapSessions(ctx context.Context, node routing.NodeID, token string) nodeReap {
	var st nodeReap
	// Re-check: the node may have come back during the scan/lock window.
	if alive, err := uc.leases.LeaseAlive(ctx, node); err != nil || alive {
		st.leaseAlive = alive
		st.stopped = "lease_alive_or_unknown"
		return st
	}
	sessions, err := uc.registry.SessionsOfNode(ctx, node)
	if err != nil {
		uc.log.Warn("routing: reap list failed", "node_id", node.String(), "err", err)
		st.stopped = "list_failed"
		return st
	}
	for lo := 0; lo < len(sessions); lo += uc.batch {
		if lo > 0 {
			owned, err := uc.leases.RenewReapLock(ctx, node, token, uc.lockTTL)
			if err != nil {
				st.stopped = "lock_renew_failed"
				return st
			}
			if !owned {
				st.lockLost = true
				st.stopped = "lock_lost"
				return st
			}
		}
		if ctx.Err() != nil {
			st.stopped = "deadline"
			return st
		}
		// memberEpoch is each session's epoch recorded in reg:node at
		// snapshot time (== s.Epoch as read by SessionsOfNode). A higher
		// live epoch (re-assert) is kept by the fence in reap.lua.
		for _, r := range uc.registry.ReapBatch(ctx, sessions[lo:min(lo+uc.batch, len(sessions))]) {
			if r.Err != nil {
				st.failed++
				continue
			}
			switch r.Outcome {
			case port.ReapRemoved:
				st.removed++
			case port.ReapAlreadyGone:
				st.gone++
			case port.ReapMovedNode:
				st.moved++
			case port.ReapLeaseAlive:
				st.leaseAlive = true
			default:
				st.kept++
			}
		}
		if st.leaseAlive {
			st.stopped = "lease_alive"
			return st
		}
	}
	return st
}
