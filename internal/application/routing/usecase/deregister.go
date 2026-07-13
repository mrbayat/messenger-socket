package usecase

import (
	"context"

	"socket-gateway-service/internal/application/routing/port"
	"socket-gateway-service/internal/application/routing/state"
	"socket-gateway-service/internal/domain/routing"
)

// DeregisterConnection removes a session on disconnect. It reads the
// authoritative local record (which carries the exact epoch), drops it
// locally, then runs the fenced compare-and-delete in the registry so a
// delayed cleanup can never clobber a newer reconnect.
type DeregisterConnection struct {
	registry port.ConnectionRegistry
	epochs   port.EpochAllocator
	table    *state.SessionTable
	metrics  port.Metrics
	log      port.Logger
}

// NewDeregisterConnection wires the use case.
func NewDeregisterConnection(
	registry port.ConnectionRegistry, epochs port.EpochAllocator, table *state.SessionTable,
	metrics port.Metrics, log port.Logger,
) *DeregisterConnection {
	return &DeregisterConnection{registry, epochs, table, metrics, log}
}

// Handle deregisters the socket. Unknown socket (never registered here) is a
// no-op. Registry errors are logged, not propagated — the TTL backstop and
// reaper are the safety net.
func (uc *DeregisterConnection) Handle(ctx context.Context, socketID routing.SocketID) {
	sess, ok := uc.table.Remove(socketID)
	if !ok {
		return
	}
	uc.epochs.Forget(socketID)

	if _, err := uc.registry.Deregister(ctx, sess); err != nil {
		uc.log.Warn("routing: deregister failed (TTL/reaper will reclaim)",
			"socket_id", socketID.String(), "user_id", sess.UserID.String(), "err", err)
	}
	uc.metrics.SetRegisteredConnections(uc.table.Len())
}
