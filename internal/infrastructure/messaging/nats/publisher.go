package nats

import (
	"context"

	"github.com/matfagroup/otelkit/natskit"
	natsc "github.com/nats-io/nats.go"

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
	msg := &natsc.Msg{
		Subject: subject,
		Data:    data,
	}
	if err := natskit.Publish(ctx, c.conn, msg); err != nil {
		return wrapOp("publish", subject, err)
	}
	return nil
}
