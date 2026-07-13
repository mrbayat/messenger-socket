package port

import (
	"time"

	"socket-gateway-service/internal/domain/routing"
)

// Metrics is the routing observability port (RED/USE). All methods must be
// concurrency-safe and cheap. NoopMetrics is the allocation-free default.
type Metrics interface {
	ObserveRoutingLatency(d time.Duration)
	ObserveRegistryLookupLatency(d time.Duration)
	ObservePublishLatency(d time.Duration)
	ObserveLocalEmitLatency(d time.Duration)
	IncRoutingFailure()
	IncMiss(reason routing.MissReason)
	IncStaleCleanup(n int)
	IncHeartbeatFailure()
	SetInboxQueueLength(shard int, n int)
	IncInboxDropped()
	IncMessagesDispatched()
	ObserveCacheHit(hit bool)
	IncTransportError()
	IncReapRun()
	SetRegisteredConnections(n int)
}

// NoopMetrics is the default sink.
type NoopMetrics struct{}

func (NoopMetrics) ObserveRoutingLatency(time.Duration)        {}
func (NoopMetrics) ObserveRegistryLookupLatency(time.Duration) {}
func (NoopMetrics) ObservePublishLatency(time.Duration)        {}
func (NoopMetrics) ObserveLocalEmitLatency(time.Duration)      {}
func (NoopMetrics) IncRoutingFailure()                         {}
func (NoopMetrics) IncMiss(routing.MissReason)                 {}
func (NoopMetrics) IncStaleCleanup(int)                        {}
func (NoopMetrics) IncHeartbeatFailure()                       {}
func (NoopMetrics) SetInboxQueueLength(int, int)               {}
func (NoopMetrics) IncInboxDropped()                           {}
func (NoopMetrics) IncMessagesDispatched()                     {}
func (NoopMetrics) ObserveCacheHit(bool)                       {}
func (NoopMetrics) IncTransportError()                         {}
func (NoopMetrics) IncReapRun()                                {}
func (NoopMetrics) SetRegisteredConnections(int)               {}

var _ Metrics = NoopMetrics{}
