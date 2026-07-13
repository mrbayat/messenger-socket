package pubsub

import (
	"context"
	"fmt"

	"socket-gateway-service/internal/application/routing/port"
	"socket-gateway-service/internal/domain/routing"
	"socket-gateway-service/internal/infrastructure/routing/identity"
)

// Publisher implements port.RoutingPublisher over the transport. It addresses
// exactly one destination node inbox shard per call — never broadcast.
type Publisher struct {
	transport port.TransportAdapter
	clock     port.Clock
	metrics   port.Metrics
}

// NewPublisher wires the publisher.
func NewPublisher(t port.TransportAdapter, clock port.Clock, metrics port.Metrics) *Publisher {
	if metrics == nil {
		metrics = port.NoopMetrics{}
	}
	return &Publisher{transport: t, clock: clock, metrics: metrics}
}

var _ port.RoutingPublisher = (*Publisher)(nil)

// PublishToNode encodes the envelope and publishes to inbox:{node}:{shard},
// returning the subscriber count (0 => resubscribe gap / node down).
func (p *Publisher) PublishToNode(ctx context.Context, node routing.NodeID, shard int, env port.InboxEnvelope) (int, error) {
	b, err := encodeEnvelope(env)
	if err != nil {
		return 0, fmt.Errorf("routing publisher: encode: %w", err)
	}
	start := p.clock.Now()
	receivers, err := p.transport.Publish(ctx, identity.ChannelFor(node, shard), b)
	p.metrics.ObservePublishLatency(p.clock.Now().Sub(start))
	return receivers, err
}
