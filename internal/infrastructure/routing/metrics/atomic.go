// Package metrics provides a dependency-free atomic implementation of the
// routing Metrics port. A Prometheus adapter can drop in behind the same
// port later.
package metrics

import (
	"sync/atomic"
	"time"

	"socket-gateway-service/internal/application/routing/port"
	"socket-gateway-service/internal/domain/routing"
)

// Atomic implements port.Metrics with lock-free counters. Latencies are kept
// as count+sum (nanoseconds) for a mean; a histogram adapter can replace this.
type Atomic struct {
	routingLatCount, routingLatSum atomic.Int64
	lookupLatCount, lookupLatSum   atomic.Int64
	publishLatCount, publishLatSum atomic.Int64
	emitLatCount, emitLatSum       atomic.Int64

	routingFailures  atomic.Int64
	missNoConn       atomic.Int64
	missSocketGone   atomic.Int64
	missInboxOver    atomic.Int64
	missPublishFail  atomic.Int64
	missRegistryDown atomic.Int64

	staleCleanup      atomic.Int64
	heartbeatFailures atomic.Int64
	inboxDropped      atomic.Int64
	dispatched        atomic.Int64
	cacheHits         atomic.Int64
	cacheMisses       atomic.Int64
	transportErrors   atomic.Int64
	reapRuns          atomic.Int64
	registered        atomic.Int64
	inboxQueueLen     atomic.Int64 // last-set aggregate (max across shards)
}

// New builds a zeroed sink.
func New() *Atomic { return &Atomic{} }

func (m *Atomic) ObserveRoutingLatency(d time.Duration) {
	m.routingLatCount.Add(1)
	m.routingLatSum.Add(d.Nanoseconds())
}
func (m *Atomic) ObserveRegistryLookupLatency(d time.Duration) {
	m.lookupLatCount.Add(1)
	m.lookupLatSum.Add(d.Nanoseconds())
}
func (m *Atomic) ObservePublishLatency(d time.Duration) {
	m.publishLatCount.Add(1)
	m.publishLatSum.Add(d.Nanoseconds())
}
func (m *Atomic) ObserveLocalEmitLatency(d time.Duration) {
	m.emitLatCount.Add(1)
	m.emitLatSum.Add(d.Nanoseconds())
}
func (m *Atomic) IncRoutingFailure() { m.routingFailures.Add(1) }
func (m *Atomic) IncMiss(reason routing.MissReason) {
	switch reason {
	case routing.MissNoConnection:
		m.missNoConn.Add(1)
	case routing.MissSocketGone:
		m.missSocketGone.Add(1)
	case routing.MissInboxOverflow:
		m.missInboxOver.Add(1)
	case routing.MissPublishFailed:
		m.missPublishFail.Add(1)
	case routing.MissRegistryUnavailable:
		m.missRegistryDown.Add(1)
	}
}
func (m *Atomic) IncStaleCleanup(n int)        { m.staleCleanup.Add(int64(n)) }
func (m *Atomic) IncHeartbeatFailure()         { m.heartbeatFailures.Add(1) }
func (m *Atomic) SetInboxQueueLength(_, n int) { m.inboxQueueLen.Store(int64(n)) }
func (m *Atomic) IncInboxDropped()             { m.inboxDropped.Add(1) }
func (m *Atomic) IncMessagesDispatched()       { m.dispatched.Add(1) }
func (m *Atomic) ObserveCacheHit(hit bool) {
	if hit {
		m.cacheHits.Add(1)
	} else {
		m.cacheMisses.Add(1)
	}
}
func (m *Atomic) IncTransportError()             { m.transportErrors.Add(1) }
func (m *Atomic) IncReapRun()                    { m.reapRuns.Add(1) }
func (m *Atomic) SetRegisteredConnections(n int) { m.registered.Store(int64(n)) }

var _ port.Metrics = (*Atomic)(nil)
