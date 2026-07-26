package nats

import (
	"context"

	"socket-gateway-service/internal/application/port"
)

var _ port.Publisher = (*Client)(nil)

// Publish implements port.Publisher — core NATS fire-and-forget publish.
func (c *Client) Publish(ctx context.Context, subject string, data []byte) error {
	if err := ctx.Err(); err != nil {
		return wrapOp("publish", subject, err)
	}
	if err := requireSubject(subject); err != nil {
		return wrapOp("publish", subject, err)
	}

	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed || c.conn == nil {
		return wrapOp("publish", subject, ErrClientClosed)
	}
	if err := c.conn.Publish(subject, data); err != nil {
		return wrapOp("publish", subject, err)
	}
	return nil
}
