// Package heartbeat implements port.HeartbeatManager: node-lease renewal, the
// batched/pipelined per-session TTL refresh, node re-assertion after a lease
// lapse, and the reaper tick. Per-socket heartbeats never hit Dragonfly one
// op at a time — refreshes are coalesced and pipelined.
package heartbeat

import (
	"context"
	"sync"
	"sync/atomic"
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
	// BatchSize is the number of sessions per pipelined re-assert batch;
	// <= 0 means usecase.DefaultBatchSize.
	BatchSize int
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

	// reassertReq has capacity 1 and is drained by the single re-assert
	// worker: lapses coalesce into at most one pending run, and at most one
	// run is ever in progress.
	reassertReq chan struct{}
	// retryReassert asks the lease loop to request another re-assert after
	// its next successful renewal (set when a run left failures).
	retryReassert atomic.Bool

	now       func() time.Time
	newTicker func(time.Duration) (<-chan time.Time, func())
	wg        sync.WaitGroup
}

// NewManager wires the manager.
func NewManager(
	identity port.NodeIdentity, leases port.NodeLeaseStore, registry port.ConnectionRegistry,
	epochs port.EpochAllocator, table *state.SessionTable, reaper *usecase.ReapDeadNodes,
	metrics port.Metrics, log port.Logger, cfg Config,
) *Manager {
	if cfg.BatchSize <= 0 {
		cfg.BatchSize = usecase.DefaultBatchSize
	}
	return &Manager{
		identity: identity, leases: leases, registry: registry, epochs: epochs, table: table,
		reaper: reaper, metrics: metrics, log: log, cfg: cfg,
		touched:     make(chan routing.SocketID, 8192),
		reassertReq: make(chan struct{}, 1),
		now:         time.Now,
		newTicker:   realTicker,
	}
}

func realTicker(d time.Duration) (<-chan time.Time, func()) {
	t := time.NewTicker(d)
	return t.C, t.Stop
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

// Start launches the lease, re-assert, TTL-flush, and reaper loops. Returns
// immediately; loops stop when ctx is cancelled.
func (m *Manager) Start(ctx context.Context) error {
	// Establish the lease immediately so the node is visible before its first
	// renewal tick.
	sent := m.now()
	var lastRenewed time.Time
	needReassert := false
	// A fresh process is never continuous; sessions registered before this
	// lease existed may already have been reaped, so re-assert once.
	if continuous, err := m.leases.RenewLease(ctx, m.identity.NodeID(), m.cfg.LeaseTTL); err != nil {
		m.log.Warn("routing heartbeat: initial lease failed", "err", err)
		needReassert = true
	} else {
		lastRenewed = sent
		needReassert = !continuous
	}
	m.wg.Add(4)
	go m.leaseLoop(ctx, lastRenewed, needReassert)
	go m.reassertLoop(ctx)
	go m.ttlFlushLoop(ctx)
	go m.reapLoop(ctx)
	return nil
}

// leaseLoop renews the lease and requests a re-assert whenever the lease may
// have lapsed. It never waits for the re-assert itself, so a long re-assert
// cannot starve renewal. lastRenewed is when the last confirmed renewal was
// sent: the lease it set cannot expire before lastRenewed + LeaseTTL.
func (m *Manager) leaseLoop(ctx context.Context, lastRenewed time.Time, needReassert bool) {
	defer m.wg.Done()
	tick, stop := m.newTicker(m.cfg.LeaseRenew)
	defer stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick:
			sent := m.now()
			continuous, err := m.leases.RenewLease(ctx, m.identity.NodeID(), m.cfg.LeaseTTL)
			if err != nil {
				if ctx.Err() != nil {
					return
				}
				m.metrics.IncHeartbeatFailure()
				m.log.Warn("routing heartbeat: lease renew failed", "err", err)
				needReassert = true
				continue
			}
			lapsed := !continuous || lastRenewed.IsZero() || m.now().Sub(lastRenewed) > m.cfg.LeaseTTL
			lastRenewed = sent
			retry := m.retryReassert.Swap(false)
			if lapsed || needReassert || retry {
				m.log.Warn("routing heartbeat: lease may have lapsed; re-asserting local sessions",
					"continuous", continuous, "after_error", needReassert, "retry", retry)
				m.requestReassert()
				needReassert = false
			}
		}
	}
}

func (m *Manager) requestReassert() {
	select {
	case m.reassertReq <- struct{}{}:
	default: // a run is already pending
	}
}

func (m *Manager) reassertLoop(ctx context.Context) {
	defer m.wg.Done()
	for {
		select {
		case <-ctx.Done():
			return
		case <-m.reassertReq:
			m.reassertAll(ctx)
		}
	}
}

type reassertStats struct {
	sessions, registered, stale, failed, compensated, batches int
}

// reassertAll re-registers every local session with a bumped epoch, in
// pipelined batches, so a reaper that snapshotted the old epochs cannot
// remove them. The epoch is bumped only if the socket is still in the local
// table (under the table's shard lock), so a socket that disconnected is
// never resurrected locally; if it disconnects while its registration is in
// flight, the registration is withdrawn again (fenced to the epoch written).
// Stops early when ctx is cancelled.
func (m *Manager) reassertAll(ctx context.Context) reassertStats {
	start := m.now()
	var st reassertStats
	batch := make([]routing.Session, 0, m.cfg.BatchSize)
	m.table.ForEachChunk(m.cfg.BatchSize, func(chunk []routing.Session) bool {
		if ctx.Err() != nil {
			return false
		}
		batch = batch[:0]
		for _, s := range chunk {
			bumped, ok := m.table.Update(s.SocketID, func(cur routing.Session) (routing.Session, bool) {
				return cur.WithEpoch(m.epochs.Next(cur.SocketID)), true
			})
			if ok {
				batch = append(batch, bumped)
			}
		}
		if len(batch) == 0 {
			return true
		}
		st.batches++
		st.sessions += len(batch)
		for i, r := range m.registry.RegisterBatch(ctx, batch, m.cfg.ConnTTL) {
			switch {
			case r.Err != nil:
				st.failed++
			case !r.Won:
				st.stale++
			default:
				st.registered++
			}
			if r.Err == nil && !r.Won {
				continue
			}
			s := batch[i]
			if _, still := m.table.Get(s.SocketID); !still {
				if _, err := m.registry.Deregister(ctx, s); err != nil {
					m.log.Warn("routing heartbeat: withdraw re-assert of closed socket failed",
						"socket_id", s.SocketID.String(), "err", err)
				}
				st.compensated++
			}
		}
		return true
	})
	if st.failed > 0 {
		m.retryReassert.Store(true)
	}
	m.log.Info("routing heartbeat: re-asserted local sessions",
		"count", st.sessions, "registered", st.registered, "stale", st.stale, "failed", st.failed,
		"withdrawn", st.compensated, "batches", st.batches, "duration", m.now().Sub(start),
		"cancelled", ctx.Err() != nil)
	return st
}

func (m *Manager) ttlFlushLoop(ctx context.Context) {
	defer m.wg.Done()
	tick, stop := m.newTicker(m.cfg.ConnRefresh)
	defer stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick:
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
	defer m.wg.Done()
	tick, stop := m.newTicker(m.cfg.ReapScan)
	defer stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick:
			if _, err := m.reaper.Run(ctx); err != nil {
				m.log.Warn("routing heartbeat: reap failed", "err", err)
			}
		}
	}
}
