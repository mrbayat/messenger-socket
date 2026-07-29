package nats

import (
	"context"
	"fmt"
	"log/slog"
	"sync"

	"github.com/matfagroup/otelkit/logkit"
	natsc "github.com/nats-io/nats.go"

	"socket-gateway-service/internal/infrastructure/config"
)

// Client owns a single *nats.Conn and implements port.Publisher.
// Constructed once at process start; Close/Drain is idempotent.
type Client struct {
	conn *natsc.Conn

	mu     sync.Mutex
	closed bool
}

// New connects to the configured NATS servers and returns a Wire cleanup
// that drains the connection on partial-init failure or process shutdown.
func New(cfg config.NATSConfig) (*Client, func(), error) {
	nc, err := natsc.Connect(connectURL(cfg.URL), buildOptions(cfg)...)
	if err != nil {
		return nil, nil, fmt.Errorf("nats: connect: %w", err)
	}

	c := &Client{conn: nc}
	slog.Info("nats connected",
		slog.String("url", nc.ConnectedUrl()),
		slog.String("client", cfg.ClientName),
		logkit.Component("nats"),
	)

	return c, func() { _ = c.Close() }, nil
}

// HealthCheck verifies the connection is up. Honours ctx cancellation.
func (c *Client) HealthCheck(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return fmt.Errorf("nats: health check: %w", err)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed || c.conn == nil {
		return ErrClientClosed
	}
	if !c.conn.IsConnected() {
		return fmt.Errorf("nats: health check: not connected")
	}
	return nil
}

// Close drains in-flight messages then closes the connection. Safe to
// call multiple times.
func (c *Client) Close() error {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return nil
	}
	c.closed = true
	nc := c.conn
	c.mu.Unlock()

	if nc == nil {
		return nil
	}
	if err := nc.Drain(); err != nil {
		nc.Close()
		return fmt.Errorf("nats: drain: %w", err)
	}
	return nil
}
