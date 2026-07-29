// Package pubsub implements the directed-routing node-inbox transport over
// DragonflyDB pub/sub, using a DEDICATED redis client (separate from the app
// cache) with explicit timeouts. Publish surfaces the subscriber count so a
// resubscribe gap (zero receivers) is reported as a miss by the caller.
package pubsub

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/matfagroup/otelkit/rediskit"
	"github.com/redis/go-redis/v9"

	"socket-gateway-service/internal/application/routing/port"
)

// Options configures the dedicated transport client. Timeouts are explicit —
// no reliance on library defaults on the delivery hot path.
type Options struct {
	Addr         string
	Password     string
	DB           int
	PoolSize     int
	MinIdleConns int
	DialTimeout  time.Duration
	WriteTimeout time.Duration
	// ReadTimeout applies to command replies (e.g. PUBLISH); subscription
	// receives block on context, not this.
	ReadTimeout time.Duration
}

// Transport implements port.TransportAdapter.
type Transport struct {
	client  *redis.Client
	metrics port.Metrics
}

// New builds the transport client and verifies reachability with a PING.
func New(ctx context.Context, o Options, metrics port.Metrics) (*Transport, func(), error) {
	if metrics == nil {
		metrics = port.NoopMetrics{}
	}
	c := redis.NewClient(&redis.Options{
		Addr:         o.Addr,
		Password:     o.Password,
		DB:           o.DB,
		PoolSize:     o.PoolSize,
		MinIdleConns: o.MinIdleConns,
		DialTimeout:  o.DialTimeout,
		WriteTimeout: o.WriteTimeout,
		ReadTimeout:  o.ReadTimeout,
	})
	rediskit.Instrument(c)
	if err := c.Ping(ctx).Err(); err != nil {
		_ = c.Close()
		return nil, nil, fmt.Errorf("routing transport: ping: %w", err)
	}
	t := &Transport{client: c, metrics: metrics}
	return t, func() { _ = t.Close() }, nil
}

var _ port.TransportAdapter = (*Transport)(nil)

// Publish sends payload to channel and returns the number of subscribers that
// received it (0 => destination node not currently subscribed).
func (t *Transport) Publish(ctx context.Context, channel string, payload []byte) (int, error) {
	n, err := t.client.Publish(ctx, channel, payload).Result()
	if err != nil {
		t.metrics.IncTransportError()
		return 0, fmt.Errorf("routing transport publish: %w", err)
	}
	return int(n), nil
}

// Subscribe subscribes to channels and returns a fan-in channel of received
// messages. go-redis owns reconnect + re-subscribe; on a receive error that
// is not context cancellation we log, count it, and retry (the PubSub
// re-establishes underneath). The returned channel closes when ctx is done.
func (t *Transport) Subscribe(ctx context.Context, channels ...string) (<-chan port.TransportMessage, error) {
	if len(channels) == 0 {
		return nil, errors.New("routing transport: no channels")
	}
	ps := t.client.Subscribe(ctx, channels...)
	// Ensure the subscription is established before returning.
	if _, err := ps.Receive(ctx); err != nil {
		_ = ps.Close()
		return nil, fmt.Errorf("routing transport subscribe: %w", err)
	}
	out := make(chan port.TransportMessage, 256)
	go func() {
		defer close(out)
		defer func() { _ = ps.Close() }()
		for {
			msg, err := ps.ReceiveMessage(ctx)
			if err != nil {
				if ctx.Err() != nil {
					return
				}
				t.metrics.IncTransportError()
				slog.Warn("routing transport: receive error (will retry)", "err", err)
				// Brief backoff to avoid a hot loop on a persistent error;
				// the PubSub auto-reconnects underneath.
				select {
				case <-ctx.Done():
					return
				case <-time.After(200 * time.Millisecond):
				}
				continue
			}
			select {
			case out <- port.TransportMessage{Channel: msg.Channel, Payload: []byte(msg.Payload)}:
			case <-ctx.Done():
				return
			}
		}
	}()
	return out, nil
}

// HealthCheck pings the transport client.
func (t *Transport) HealthCheck(ctx context.Context) error {
	if t == nil || t.client == nil {
		return errors.New("routing transport: closed")
	}
	return t.client.Ping(ctx).Err()
}

// Close releases the client.
func (t *Transport) Close() error {
	if t == nil || t.client == nil {
		return nil
	}
	err := t.client.Close()
	t.client = nil
	return err
}
