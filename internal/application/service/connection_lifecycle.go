package service

import (
	"context"

	"github.com/matfa/api-gateway-websocket/internal/application/port"
)

// ConnectionLifecycle bundles the three callbacks the WS transport needs
// from the application layer. It is a thin adapter over GatewayService so
// the transport package depends only on this small interface (ISP).
type ConnectionLifecycle struct {
	gw *GatewayService
}

// NewConnectionLifecycle wraps gw.
func NewConnectionLifecycle(gw *GatewayService) *ConnectionLifecycle {
	return &ConnectionLifecycle{gw: gw}
}

// OnConnect is invoked after the WS handshake succeeds.
func (c *ConnectionLifecycle) OnConnect(ctx context.Context, conn port.Connection) {
	c.gw.OnConnect(ctx, conn)
}

// OnDisconnect is invoked once the connection's pumps have exited.
func (c *ConnectionLifecycle) OnDisconnect(conn port.Connection) {
	c.gw.OnDisconnect(conn)
}

// OnFrame is invoked once per inbound frame.
func (c *ConnectionLifecycle) OnFrame(ctx context.Context, conn port.Connection, frame []byte) {
	c.gw.OnFrame(ctx, conn, frame)
}
