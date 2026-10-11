package usecase

import (
	"context"

	"socket-gateway-service/internal/application/routing/port"
	"socket-gateway-service/internal/domain/routing"
)

// Deduper is the edge idempotency gate: Seen(key) returns true if the key was
// already observed within its retention window (bounded, TTL'd). Implemented
// in infrastructure; kept as a port so the use case stays pure.
type Deduper interface {
	Seen(key string) bool
}

// DispatchInbound handles one InboxEnvelope that arrived on this node's
// inbox: it dedups per (messageId, socketId), emits to each LOCAL socket, and
// reports a SocketGone miss for any socket no longer present here.
type DispatchInbound struct {
	local   port.LocalSocketDispatcher
	dedup   Deduper
	misses  port.MissReporter
	clock   port.Clock
	metrics port.Metrics
	log     port.Logger
}

// NewDispatchInbound wires the use case.
func NewDispatchInbound(
	local port.LocalSocketDispatcher, dedup Deduper, misses port.MissReporter,
	clock port.Clock, metrics port.Metrics, log port.Logger,
) *DispatchInbound {
	return &DispatchInbound{local, dedup, misses, clock, metrics, log}
}

// Handle dispatches one envelope. Each (messageId, socketId) is emitted at
// most once — a duplicate publish never double-emits to a client.
func (uc *DispatchInbound) Handle(ctx context.Context, env port.InboxEnvelope) {
	for _, tg := range env.Targets {
		if uc.dedup.Seen(env.MessageID + "|" + tg.SocketID.String()) {
			continue // already delivered on this node
		}
		start := uc.clock.Now()
		emitCtx := port.ContextWithDeliveryUserID(ctx, tg.UserID.String())
		found, err := uc.local.EmitLocal(emitCtx, tg.SocketID, env.Event, env.Payload)
		uc.metrics.ObserveLocalEmitLatency(uc.clock.Now().Sub(start))
		if err != nil {
			uc.log.Warn("routing: local emit error", "socket_id", tg.SocketID.String(), "err", err)
		}
		if !found {
			uc.metrics.IncMiss(routing.MissSocketGone)
			uc.misses.ReportMiss(ctx, routing.DeliveryMiss{
				MessageID:  env.MessageID,
				UserID:     tg.UserID,
				DeviceID:   tg.DeviceID,
				Reason:     routing.MissSocketGone,
				ObservedAt: uc.clock.Now(),
				TraceID:    env.TraceID,
			})
			continue
		}
		uc.metrics.IncMessagesDispatched()
	}
}
