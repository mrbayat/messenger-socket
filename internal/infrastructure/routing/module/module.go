// Package module assembles the directed-routing subsystem from its adapters
// and exposes the handful of entry points the composition root needs:
//   - Router      (port.MessageRouter)   — producers call this instead of the
//     old Socket.IO Emitter.
//   - Register / Deregister use cases     — the connect/disconnect hooks call
//     these instead of joining/leaving rooms.
//   - Heartbeat   (TouchSession)          — the HEARTBEAT handler calls this.
//   - Start / Close                       — lifecycle for the node inbox
//     dispatcher + heartbeat/reaper loops.
//
// Constructor injection only; no globals. Building this struct also
// type-checks the entire dependency graph.
package module

import (
	"context"
	"time"

	"github.com/zishang520/socket.io/v2/socket"

	appport "socket-gateway-service/internal/application/port"
	"socket-gateway-service/internal/application/routing/port"
	"socket-gateway-service/internal/application/routing/state"
	"socket-gateway-service/internal/application/routing/usecase"
	"socket-gateway-service/internal/infrastructure/config"
	"socket-gateway-service/internal/infrastructure/routing/dedup"
	"socket-gateway-service/internal/infrastructure/routing/dragonfly"
	"socket-gateway-service/internal/infrastructure/routing/epoch"
	"socket-gateway-service/internal/infrastructure/routing/heartbeat"
	"socket-gateway-service/internal/infrastructure/routing/identity"
	"socket-gateway-service/internal/infrastructure/routing/localdispatch"
	"socket-gateway-service/internal/infrastructure/routing/logadapter"
	rmetrics "socket-gateway-service/internal/infrastructure/routing/metrics"
	"socket-gateway-service/internal/infrastructure/routing/pubsub"
	"socket-gateway-service/internal/infrastructure/routing/resolver"
)

// systemClock is the production Clock.
type systemClock struct{}

func (systemClock) Now() time.Time { return time.Now() }

// Module is the assembled subsystem.
type Module struct {
	Router     port.MessageRouter
	Register   *usecase.RegisterConnection
	Deregister *usecase.DeregisterConnection
	Heartbeat  port.HeartbeatManager
	Metrics    *rmetrics.Atomic

	dispatcher port.NodeDispatcher
	closeFns   []func()
}

// New builds the subsystem. cache is the shared app Cache client;
// transportOpts configures the DEDICATED pub/sub client (separate from cache);
// misses is the durable-path hand-off (out of scope). Returns the module and
// a cleanup.
func New(
	ctx context.Context,
	cache appport.Cache,
	io *socket.Server,
	rcfg config.RoutingConfig,
	transportOpts pubsub.Options,
	misses port.MissReporter,
) (*Module, func(), error) {
	clock := systemClock{}
	log := logadapter.New()
	metrics := rmetrics.New()

	id, err := identity.New(rcfg.NodeID, rcfg.InboxShards)
	if err != nil {
		return nil, nil, err
	}

	registry := dragonfly.NewRegistry(cache, log)
	candidateTTL := rcfg.ReapGrace + 5*rcfg.ReapScan
	leaseStore := dragonfly.NewLeaseStore(cache, time.Now, candidateTTL)

	epochs := epoch.NewAllocator(rcfg.InboxShards * 16)
	table := state.NewSessionTable(0)

	transport, closeTransport, err := pubsub.New(ctx, transportOpts, metrics)
	if err != nil {
		return nil, nil, err
	}

	res := resolver.New(registry, clock, metrics, rcfg.InboxShards, rcfg.ResolveCacheTTL, rcfg.ResolveCacheMax)
	publisher := pubsub.NewPublisher(transport, clock, metrics)
	router := usecase.NewDeliverMessage(res, publisher, misses, clock, metrics, log)

	localDispatcher := localdispatch.New(io)
	deduper := dedup.NewTTLSet(rcfg.DedupMax, rcfg.DedupTTL, time.Now)
	dispatchUC := usecase.NewDispatchInbound(localDispatcher, deduper, misses, clock, metrics, log)
	nodeDispatcher := pubsub.NewNodeDispatcher(transport, id, dispatchUC, misses, metrics, rcfg.InboxQueueSize)

	reapUC := usecase.NewReapDeadNodes(leaseStore, registry, metrics, log, rcfg.ReapGrace, rcfg.ReapLockTTL)
	hb := heartbeat.NewManager(id, leaseStore, registry, epochs, table, reapUC, metrics, log, heartbeat.Config{
		LeaseTTL:    rcfg.LeaseTTL,
		LeaseRenew:  rcfg.LeaseRenew,
		ConnTTL:     rcfg.ConnTTL,
		ConnRefresh: rcfg.ConnRefreshWindow,
		ReapScan:    rcfg.ReapScan,
	})

	registerUC := usecase.NewRegisterConnection(registry, epochs, id, table, clock, metrics, log, rcfg.ConnTTL)
	deregisterUC := usecase.NewDeregisterConnection(registry, epochs, table, metrics, log)

	m := &Module{
		Router:     router,
		Register:   registerUC,
		Deregister: deregisterUC,
		Heartbeat:  hb,
		Metrics:    metrics,
		dispatcher: nodeDispatcher,
		closeFns:   []func(){closeTransport, registry.Close},
	}
	cleanup := func() {
		for _, fn := range m.closeFns {
			fn()
		}
		// Best-effort deregister of this node's lease on shutdown.
		_ = leaseStore.Deregister(context.Background(), id.NodeID())
	}
	return m, cleanup, nil
}

// Start launches the node inbox dispatcher and the heartbeat/reaper loops.
// Both run until ctx is cancelled. Returns when the dispatcher subscription is
// established (or fails).
func (m *Module) Start(ctx context.Context) error {
	if err := m.Heartbeat.Start(ctx); err != nil {
		return err
	}
	// The dispatcher's Run blocks; own its goroutine here.
	errc := make(chan error, 1)
	go func() { errc <- m.dispatcher.Run(ctx) }()
	// Give Subscribe a moment to establish; a Subscribe failure surfaces fast.
	select {
	case err := <-errc:
		return err
	case <-time.After(200 * time.Millisecond):
		return nil
	}
}
