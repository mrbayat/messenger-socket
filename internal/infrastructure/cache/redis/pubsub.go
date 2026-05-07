package redis

import (
	"context"
	"errors"
	"fmt"
	"sync"

	goredis "github.com/go-redis/redis/v7"

	"github.com/matfa/api-gateway-websocket/internal/application/port"
)

// PubSub adapts go-redis/v7's Pub/Sub to the application's PubSub port.
//
// go-redis maintains a single *goredis.PubSub through which channels can
// be added and removed at any time and which transparently re-subscribes
// on reconnect. We keep our own channel set so callers (and Subscribe
// idempotency checks) can ask "are we subscribed to X" without poking
// internal go-redis state.
type PubSub struct {
	client *goredis.Client
	out    chan port.PubSubMessage

	mu       sync.Mutex
	pubsub   *goredis.PubSub
	channels map[string]struct{}
	closed   bool
	wg       sync.WaitGroup
	stop     chan struct{}
}

// NewPubSub builds a PubSub backed by the given client. bufferSize bounds
// the inbound channel that Messages() returns; sustained slow consumers
// experience back-pressure on the pump goroutine, which then back-pressures
// Redis itself.
func NewPubSub(client *goredis.Client, bufferSize int) (*PubSub, func(), error) {
	if client == nil {
		return nil, nil, errors.New("redis pubsub: nil client")
	}
	if bufferSize <= 0 {
		bufferSize = 1024
	}
	p := &PubSub{
		client:   client,
		out:      make(chan port.PubSubMessage, bufferSize),
		channels: make(map[string]struct{}),
		stop:     make(chan struct{}),
	}
	return p, func() { _ = p.Close() }, nil
}

// Publish sends payload on channel. Honours ctx cancellation by returning
// the context error if ctx is already done before the publish completes.
func (p *PubSub) Publish(ctx context.Context, channel string, payload []byte) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	cmd := p.client.WithContext(ctx).Publish(channel, payload)
	if err := cmd.Err(); err != nil {
		return fmt.Errorf("redis pubsub publish %q: %w", channel, err)
	}
	return nil
}

// Subscribe registers interest in channel. Idempotent.
func (p *PubSub) Subscribe(channel string) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return errors.New("redis pubsub: closed")
	}
	if _, ok := p.channels[channel]; ok {
		return nil
	}
	if err := p.ensureLocked(channel); err != nil {
		return err
	}
	p.channels[channel] = struct{}{}
	return nil
}

// Unsubscribe drops interest in channel.
func (p *PubSub) Unsubscribe(channel string) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return nil
	}
	if _, ok := p.channels[channel]; !ok {
		return nil
	}
	delete(p.channels, channel)
	if p.pubsub == nil {
		return nil
	}
	if err := p.pubsub.Unsubscribe(channel); err != nil {
		return fmt.Errorf("redis pubsub unsubscribe %q: %w", channel, err)
	}
	return nil
}

// Messages exposes the inbound stream. The channel is closed by Close.
func (p *PubSub) Messages() <-chan port.PubSubMessage { return p.out }

// HealthCheck pings the underlying Redis connection.
func (p *PubSub) HealthCheck(ctx context.Context) error {
	return p.client.WithContext(ctx).Ping().Err()
}

// Close stops the pump and unsubscribes everything. Safe to call multiple
// times.
func (p *PubSub) Close() error {
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return nil
	}
	p.closed = true
	pubsub := p.pubsub
	p.pubsub = nil
	close(p.stop)
	p.mu.Unlock()

	var err error
	if pubsub != nil {
		err = pubsub.Close()
	}
	p.wg.Wait()
	close(p.out)
	if err != nil {
		return fmt.Errorf("redis pubsub close: %w", err)
	}
	return nil
}

// ensureLocked lazily creates the PubSub instance and starts the pump on
// first subscription. The caller must already hold p.mu.
func (p *PubSub) ensureLocked(initial string) error {
	if p.pubsub != nil {
		return p.pubsub.Subscribe(initial)
	}
	ps := p.client.Subscribe(initial)
	p.pubsub = ps

	p.wg.Add(1)
	go p.pump(ps)
	return nil
}

// pump moves messages from the go-redis pubsub channel onto our outbound
// channel. go-redis transparently reconnects under the hood; on permanent
// failure ps.Channel() is closed and we exit.
func (p *PubSub) pump(ps *goredis.PubSub) {
	defer p.wg.Done()
	in := ps.Channel()
	for {
		select {
		case <-p.stop:
			return
		case msg, ok := <-in:
			if !ok {
				return
			}
			select {
			case p.out <- port.PubSubMessage{
				Channel: msg.Channel,
				Payload: []byte(msg.Payload),
			}:
			case <-p.stop:
				return
			}
		}
	}
}
