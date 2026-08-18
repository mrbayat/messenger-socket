package usecase

import (
	"context"
	"fmt"

	"socket-gateway-service/internal/application/routing/port"
	"socket-gateway-service/internal/domain/routing"
)

// DeliverMessage is the routing hot path and satisfies port.MessageRouter.
// It resolves recipients to a RoutingTable, publishes ONCE per destination
// (node,shard) bucket, and reports every non-delivery (no connection, or a
// publish that reached zero subscribers) to the MissReporter. Cost is
// O(destination_nodes * shards_touched) — never O(total_nodes).
type DeliverMessage struct {
	resolver  port.ConnectionResolver
	publisher port.RoutingPublisher
	misses    port.MissReporter
	clock     port.Clock
	metrics   port.Metrics
	log       port.Logger
}

// NewDeliverMessage wires the use case.
func NewDeliverMessage(
	resolver port.ConnectionResolver, publisher port.RoutingPublisher, misses port.MissReporter,
	clock port.Clock, metrics port.Metrics, log port.Logger,
) *DeliverMessage {
	return &DeliverMessage{resolver, publisher, misses, clock, metrics, log}
}

// Route implements port.MessageRouter.
func (uc *DeliverMessage) Route(ctx context.Context, m routing.OutboundMessage) (routing.DeliveryOutcome, error) {
	if err := m.Validate(); err != nil {
		return routing.DeliveryOutcome{}, err
	}
	start := uc.clock.Now()
	outcome := routing.DeliveryOutcome{}

	res, err := uc.resolver.Resolve(ctx, m)
	// Report resolution-time misses regardless of error (partial results are
	// still actionable by the durable path).
	for _, miss := range res.Misses {
		uc.report(ctx, miss)
		outcome.Misses = append(outcome.Misses, miss)
	}
	if err != nil {
		uc.metrics.IncRoutingFailure()
		uc.metrics.ObserveRoutingLatency(uc.clock.Now().Sub(start))
		return outcome, err
	}

	outcome.Targets = res.Table.Len()
	for _, b := range res.Table.Buckets() {
		fmt.Println("11111111111111 > ", b.NodeID, b.Shard, b.SocketIDs)
		targets := make([]port.InboxTarget, 0, len(b.SocketIDs))
		for _, sid := range b.SocketIDs {
			rcpt := res.Identity[sid]
			targets = append(targets, port.InboxTarget{SocketID: sid, UserID: rcpt.UserID, DeviceID: rcpt.DeviceID})
		}
		env := port.InboxEnvelope{
			MessageID: m.MessageID,
			Targets:   targets,
			Payload:   m.Payload,
			TraceID:   m.TraceID,
		}
		receivers, perr := uc.publisher.PublishToNode(ctx, b.NodeID, b.Shard, env)
		if perr != nil || receivers == 0 {
			// The whole bucket missed: report per target socket's identity.
			for _, tg := range targets {
				uc.report(ctx, routing.DeliveryMiss{
					MessageID:  m.MessageID,
					UserID:     tg.UserID,
					DeviceID:   tg.DeviceID,
					Reason:     routing.MissPublishFailed,
					ObservedAt: uc.clock.Now(),
					TraceID:    m.TraceID,
				})
				outcome.Misses = append(outcome.Misses, routing.DeliveryMiss{
					MessageID: m.MessageID, UserID: tg.UserID, DeviceID: tg.DeviceID, Reason: routing.MissPublishFailed,
				})
			}
			if perr != nil {
				uc.log.Warn("routing: publish failed", "node_id", b.NodeID.String(), "shard", b.Shard, "err", perr)
			}
			continue
		}
		outcome.Published++
	}
	uc.metrics.ObserveRoutingLatency(uc.clock.Now().Sub(start))
	return outcome, nil
}

func (uc *DeliverMessage) report(ctx context.Context, m routing.DeliveryMiss) {
	uc.metrics.IncMiss(m.Reason)
	uc.misses.ReportMiss(ctx, m)
}
