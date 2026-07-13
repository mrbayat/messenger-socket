package pubsub

import (
	"context"
	"sync"

	"socket-gateway-service/internal/application/routing/port"
	"socket-gateway-service/internal/application/routing/usecase"
	"socket-gateway-service/internal/domain/routing"
	"socket-gateway-service/pkg/logger"
)

// NodeDispatcher implements port.NodeDispatcher: it subscribes ONLY to this
// node's inbox shards, decodes envelopes, and hands each to a per-shard
// bounded worker. Per-shard single-consumer preserves per-socket FIFO;
// shallow queues shed on overflow (drop + report InboxOverflow) rather than
// buffer deep — a late real-time emit is worse than a reported miss.
type NodeDispatcher struct {
	transport port.TransportAdapter
	identity  port.NodeIdentity
	handler   *usecase.DispatchInbound
	misses    port.MissReporter
	metrics   port.Metrics
	queueSize int
}

// NewNodeDispatcher wires the dispatcher.
func NewNodeDispatcher(
	transport port.TransportAdapter, id port.NodeIdentity, handler *usecase.DispatchInbound,
	misses port.MissReporter, metrics port.Metrics, queueSize int,
) *NodeDispatcher {
	if metrics == nil {
		metrics = port.NoopMetrics{}
	}
	if queueSize < 1 {
		queueSize = 1
	}
	return &NodeDispatcher{transport, id, handler, misses, metrics, queueSize}
}

var _ port.NodeDispatcher = (*NodeDispatcher)(nil)

// Run subscribes and drains the inbox until ctx is cancelled.
func (d *NodeDispatcher) Run(ctx context.Context) error {
	channels := d.identity.InboxChannels()
	chanShard := make(map[string]int, len(channels))
	for i, ch := range channels {
		chanShard[ch] = i
	}

	sub, err := d.transport.Subscribe(ctx, channels...)
	if err != nil {
		return err
	}

	shardCh := make([]chan port.InboxEnvelope, len(channels))
	var wg sync.WaitGroup
	for i := range shardCh {
		shardCh[i] = make(chan port.InboxEnvelope, d.queueSize)
		wg.Add(1)
		go func(ch chan port.InboxEnvelope) {
			defer wg.Done()
			for env := range ch {
				d.handler.Handle(ctx, env)
			}
		}(shardCh[i])
	}
	logger.Info("routing node dispatcher started", "node_id", d.identity.NodeID().String(), "shards", len(channels))

	for msg := range sub {
		env, derr := decodeEnvelope(msg.Payload)
		if derr != nil {
			d.metrics.IncTransportError()
			logger.Warn("routing dispatcher: decode error", "channel", msg.Channel, "err", derr)
			continue
		}
		shard, ok := chanShard[msg.Channel]
		if !ok {
			shard = 0
		}
		select {
		case shardCh[shard] <- env:
			d.metrics.SetInboxQueueLength(shard, len(shardCh[shard]))
		default:
			// Backpressure: shed and report rather than block the subscriber.
			d.metrics.IncInboxDropped()
			d.reportOverflow(ctx, env)
		}
	}

	for i := range shardCh {
		close(shardCh[i])
	}
	wg.Wait()
	return nil
}

func (d *NodeDispatcher) reportOverflow(ctx context.Context, env port.InboxEnvelope) {
	for _, tg := range env.Targets {
		d.metrics.IncMiss(routing.MissInboxOverflow)
		d.misses.ReportMiss(ctx, routing.DeliveryMiss{
			MessageID: env.MessageID,
			UserID:    tg.UserID,
			DeviceID:  tg.DeviceID,
			Reason:    routing.MissInboxOverflow,
			TraceID:   env.TraceID,
		})
	}
}
