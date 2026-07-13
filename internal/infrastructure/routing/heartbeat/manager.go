// Package heartbeat implements port.HeartbeatManager: node-lease renewal, the
// batched/pipelined per-session TTL refresh, node re-assertion after a lease
// lapse, and the reaper tick. Per-socket heartbeats never hit Dragonfly one
// op at a time — refreshes are coalesced and pipelined.
package heartbeat

import (
	"context"
	"time"

	"socket-gateway-service/internal/application/routing/port"
	"socket-gateway-service/internal/application/routing/state"
	"socket-gateway-service/internal/application/routing/usecase"
	"socket-gateway-service/internal/domain/routing"
)

// Config holds the timing knobs (validated upstream in config.RoutingConfig).
type Config struct {
	LeaseTTL    time.Duration
	LeaseRenew  time.Duration
	ConnTTL     time.Duration
	ConnRefresh time.Duration
	ReapScan    time.Duration
}

const refreshChunk = 500

// Manager implements port.HeartbeatManager.
type Manager struct {
	identity port.NodeIdentity
	leases   port.NodeLeaseStore
	registry port.ConnectionRegistry
	epochs   port.EpochAllocator
	table    *state.SessionTable
	reaper   *usecase.ReapDeadNodes
	metrics  port.Metrics
	log      port.Logger
	cfg      Config

	touched chan routing.SocketID
}

// NewManager wires the manager.
func NewManager(
	identity port.NodeIdentity, leases port.NodeLeaseStore, registry port.ConnectionRegistry,
	epochs port.EpochAllocator, table *state.SessionTable, reaper *usecase.ReapDeadNodes,
	metrics port.Metrics, log port.Logger, cfg Config,
) *Manager {
	return &Manager{
		identity: identity, leases: leases, registry: registry, epochs: epochs, table: table,
		reaper: reaper, metrics: metrics, log: log, cfg: cfg,
		touched: make(chan routing.SocketID, 8192),
	}
}

var _ port.HeartbeatManager = (*Manager)(nil)

// TouchSession buffers a session for the next batched TTL flush. Non-blocking:
// a full buffer drops the touch (the next client heartbeat retries; the TTL is
// generous relative to the heartbeat cadence).
func (m *Manager) TouchSession(s routing.Session) {
	select {
	case m.touched <- s.SocketID:
	default:
	}
}

// Start launches the lease, TTL-flush, and reaper loops. Returns immediately;
// loops stop when ctx is cancelled.
func (m *Manager) Start(ctx context.Context) error {
	// Establish the lease immediately so the node is visible before its first
	// renewal tick.
	if err := m.leases.RenewLease(ctx, m.identity.NodeID(), m.cfg.LeaseTTL); err != nil {
		m.log.Warn("routing heartbeat: initial lease failed", "err", err)
	}
	go m.leaseLoop(ctx)
	go m.ttlFlushLoop(ctx)
	go m.reapLoop(ctx)
	return nil
}

func (m *Manager) leaseLoop(ctx context.Context) {
	t := time.NewTicker(m.cfg.LeaseRenew)
	defer t.Stop()
	needReassert := false
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			err := m.leases.RenewLease(ctx, m.identity.NodeID(), m.cfg.LeaseTTL)
			if err != nil {
				m.metrics.IncHeartbeatFailure()
				m.log.Warn("routing heartbeat: lease renew failed", "err", err)
				needReassert = true
				continue
			}
			if needReassert {
				// Lease recovered after a lapse: re-assert local sessions with
				// bumped epochs so any concurrent reaper's fence keeps them.
				m.reassertAll(ctx)
				needReassert = false
			}
		}
	}
}

func (m *Manager) reassertAll(ctx context.Context) {
	sessions := m.table.Snapshot()
	for _, s := range sessions {
		bumped := s.WithEpoch(m.epochs.Next(s.SocketID))
		m.table.Put(bumped)
		if _, err := m.registry.Register(ctx, bumped, m.cfg.ConnTTL); err != nil {
			m.log.Warn("routing heartbeat: re-assert failed", "socket_id", s.SocketID.String(), "err", err)
		}
	}
	m.log.Info("routing heartbeat: re-asserted local sessions", "count", len(sessions))
}

func (m *Manager) ttlFlushLoop(ctx context.Context) {
	t := time.NewTicker(m.cfg.ConnRefresh)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			m.flushTTL(ctx)
		}
	}
}

// flushTTL drains buffered touches, resolves their current sessions from the
// authoritative table, and pipelines the TTL refresh in bounded chunks.
func (m *Manager) flushTTL(ctx context.Context) {
	seen := make(map[routing.SocketID]struct{})
	batch := make([]routing.Session, 0, refreshChunk)
	flush := func() {
		if len(batch) == 0 {
			return
		}
		if err := m.registry.RefreshTTL(ctx, batch, m.cfg.ConnTTL); err != nil {
			m.log.Warn("routing heartbeat: ttl refresh failed", "n", len(batch), "err", err)
		}
		batch = batch[:0]
	}
	for {
		select {
		case sid := <-m.touched:
			if _, dup := seen[sid]; dup {
				continue
			}
			seen[sid] = struct{}{}
			if s, ok := m.table.Get(sid); ok {
				batch = append(batch, s)
				if len(batch) >= refreshChunk {
					flush()
				}
			}
		default:
			flush()
			return
		}
	}
}

func (m *Manager) reapLoop(ctx context.Context) {
	t := time.NewTicker(m.cfg.ReapScan)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			if _, err := m.reaper.Run(ctx); err != nil {
				m.log.Warn("routing heartbeat: reap failed", "err", err)
			}
		}
	}
}
