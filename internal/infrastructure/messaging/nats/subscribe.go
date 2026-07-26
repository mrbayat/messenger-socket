package nats

import (
	"strings"

	natsc "github.com/nats-io/nats.go"
)

// QueueSubscribe registers a queue-group subscription on the shared
// connection. Multiple gateway instances sharing the same queue name
// load-balance messages for the subject (Kafka consumer-group analogue).
func (c *Client) QueueSubscribe(subject, queue string, handler natsc.MsgHandler) (*natsc.Subscription, error) {
	if err := requireSubject(subject); err != nil {
		return nil, wrapOp("queue-subscribe", subject, err)
	}
	if strings.TrimSpace(queue) == "" {
		return nil, wrapOp("queue-subscribe", subject, ErrEmptyQueueGroup)
	}

	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed || c.conn == nil {
		return nil, wrapOp("queue-subscribe", subject, ErrClientClosed)
	}

	sub, err := c.conn.QueueSubscribe(subject, queue, handler)
	if err != nil {
		return nil, wrapOp("queue-subscribe", subject, err)
	}
	return sub, nil
}
