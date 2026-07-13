// Package usecase holds the directed-routing orchestration. Use cases are
// thin, depend only on ports + domain, and hold no infrastructure types.
package usecase

import (
	"context"
	"errors"
	"time"

	"socket-gateway-service/internal/application/routing/port"
	"socket-gateway-service/internal/application/routing/state"
	"socket-gateway-service/internal/domain/routing"
)

// ErrStaleRegistration is returned when the registry already holds a newer
// registration for this socket (compare-before-write lost). The caller should
// close the stale socket.
var ErrStaleRegistration = errors.New("routing: stale registration (newer epoch exists)")

// RegisterParams is the identity of a freshly connected session. NodeID is
// supplied by NodeIdentity, not the caller.
type RegisterParams struct {
	UserID   routing.UserID
	DeviceID routing.DeviceID
	SocketID routing.SocketID
	Meta     map[string]string
}

// RegisterConnection registers a new session: allocate a node-local epoch,
// record it in the authoritative local table FIRST (so re-assert can recover
// it even if the registry write fails), then fenced-register in the registry.
type RegisterConnection struct {
	registry port.ConnectionRegistry
	epochs   port.EpochAllocator
	identity port.NodeIdentity
	table    *state.SessionTable
	clock    port.Clock
	metrics  port.Metrics
	log      port.Logger
	connTTL  time.Duration
}

// NewRegisterConnection wires the use case.
func NewRegisterConnection(
	registry port.ConnectionRegistry, epochs port.EpochAllocator, identity port.NodeIdentity,
	table *state.SessionTable, clock port.Clock, metrics port.Metrics, log port.Logger, connTTL time.Duration,
) *RegisterConnection {
	return &RegisterConnection{registry, epochs, identity, table, clock, metrics, log, connTTL}
}

// Handle registers the session. On a soft registry failure it keeps the local
// entry (the liveness loop re-asserts) and returns the error for visibility.
// On a lost compare-before-write it returns ErrStaleRegistration.
func (uc *RegisterConnection) Handle(ctx context.Context, p RegisterParams) (routing.Session, error) {
	epoch := uc.epochs.Next(p.SocketID)
	sess, err := routing.NewSession(p.UserID, p.DeviceID, p.SocketID, uc.identity.NodeID(), epoch, uc.clock.Now(), p.Meta)
	if err != nil {
		return routing.Session{}, err
	}

	// Authoritative local truth first — recoverable via re-assert.
	uc.table.Put(sess)

	won, err := uc.registry.Register(ctx, sess, uc.connTTL)
	if err != nil {
		// Soft state: keep the local entry; the liveness loop re-asserts.
		uc.log.Warn("routing: register failed (kept local; will re-assert)",
			"socket_id", sess.SocketID.String(), "user_id", sess.UserID.String(), "err", err)
		return sess, err
	}
	if !won {
		// A newer registration owns this socket id — this one is stale.
		uc.table.Remove(sess.SocketID)
		uc.epochs.Forget(sess.SocketID)
		return sess, ErrStaleRegistration
	}
	uc.metrics.SetRegisteredConnections(uc.table.Len())
	return sess, nil
}
