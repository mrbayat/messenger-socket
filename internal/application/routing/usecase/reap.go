package usecase

import (
	"context"
	"time"

	"socket-gateway-service/internal/application/routing/port"
)

// ReapDeadNodes bulk-invalidates the sessions of nodes whose lease has been
// absent past the grace window. It is safe to run on every node concurrently:
// a per-node reap lock deconflicts, and every mutation is epoch+node fenced,
// so a slow-but-live node that re-asserts is never harmed.
type ReapDeadNodes struct {
	leases   port.NodeLeaseStore
	registry port.ConnectionRegistry
	metrics  port.Metrics
	log      port.Logger
	grace    time.Duration
	lockTTL  time.Duration
}

// NewReapDeadNodes wires the use case.
func NewReapDeadNodes(
	leases port.NodeLeaseStore, registry port.ConnectionRegistry, metrics port.Metrics, log port.Logger,
	grace, lockTTL time.Duration,
) *ReapDeadNodes {
	return &ReapDeadNodes{leases, registry, metrics, log, grace, lockTTL}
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
		got, err := uc.leases.AcquireReapLock(ctx, node, uc.lockTTL)
		if err != nil || !got {
			continue // another node is reaping it, or transient error
		}
		// Re-check: the node may have come back during the scan/lock window.
		if alive, err := uc.leases.LeaseAlive(ctx, node); err != nil || alive {
			continue
		}
		sessions, err := uc.registry.SessionsOfNode(ctx, node)
		if err != nil {
			uc.log.Warn("routing: reap list failed", "node_id", node.String(), "err", err)
			continue
		}
		for _, s := range sessions {
			// memberEpoch is the epoch recorded in reg:node at snapshot time
			// (== s.Epoch as read by SessionsOfNode). A higher live epoch
			// (re-assert) is kept by the fence in Reap.
			ok, err := uc.registry.Reap(ctx, s, s.Epoch)
			if err != nil {
				uc.log.Warn("routing: reap session failed",
					"node_id", node.String(), "socket_id", s.SocketID.String(), "err", err)
				continue
			}
			if ok {
				reaped++
			}
		}
		if err := uc.leases.FinalizeReap(ctx, node); err != nil {
			uc.log.Warn("routing: reap finalize failed", "node_id", node.String(), "err", err)
		}
		uc.log.Info("routing: reaped dead node", "node_id", node.String(), "sessions", len(sessions))
	}
	if reaped > 0 {
		uc.metrics.IncStaleCleanup(reaped)
	}
	return reaped, nil
}
