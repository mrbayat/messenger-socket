package kafka

import (
	"context"
	"fmt"
	"log/slog"
	"sync"

	"github.com/IBM/sarama"
	"github.com/matfagroup/otelkit/logkit"

	"socket-gateway-service/internal/infrastructure/config"
)

// Producer wraps sarama.AsyncProducer for high-throughput publishing and
// holds a sidecar sarama.Client used by HealthCheck. Both are closed on
// Close in the correct order (producer first, then client).
type Producer struct {
	inner  sarama.AsyncProducer
	client sarama.Client

	wg     sync.WaitGroup
	mu     sync.Mutex
	closed bool
}

// NewProducer constructs a tuned async producer. It also opens a long-lived
// sarama.Client used by HealthCheck so we can probe broker connectivity
// without paying the cost of a fresh client every time. The returned
// cleanup is chained by Wire on partial-init failure.
func NewProducer(cfg config.KafkaConfig) (*Producer, func(), error) {
	saramaCfg := buildConfig(cfg)

	client, err := sarama.NewClient(cfg.Brokers, saramaCfg)
	if err != nil {
		return nil, nil, fmt.Errorf("kafka producer: new client: %w", err)
	}

	prod, err := sarama.NewAsyncProducerFromClient(client)
	if err != nil {
		_ = client.Close()
		return nil, nil, fmt.Errorf("kafka producer: new async producer: %w", err)
	}

	p := &Producer{inner: prod, client: client}

	// Drain the errors channel; otherwise a stalled error reader would
	// back-pressure the whole producer pipeline. Without a logger this phase,
	// errors are written to stderr — the logger phase will replace this.
	p.wg.Add(1)
	go func() {
		defer p.wg.Done()
		for e := range prod.Errors() {
			slog.Warn("kafka producer error",
				slog.String("topic", e.Msg.Topic),
				slog.String("error", e.Err.Error()),
				logkit.Component("kafka"),
			)
		}
	}()

	return p, func() { _ = p.Close() }, nil
}

// HealthCheck refreshes broker metadata. It returns an error if the broker
// list cannot be queried, which covers most "broker down" scenarios.
func (p *Producer) HealthCheck(_ context.Context) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return ErrProducerClosed
	}
	return p.client.RefreshMetadata()
}

// Close shuts the async producer down — flushing pending messages — then
// closes the sidecar client. Safe to call multiple times.
func (p *Producer) Close() error {
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return nil
	}
	p.closed = true
	p.mu.Unlock()

	prodErr := p.inner.Close() // also closes Errors() so the drain goroutine exits.
	p.wg.Wait()

	clientErr := p.client.Close()

	switch {
	case prodErr != nil:
		return fmt.Errorf("kafka producer: close: %w", prodErr)
	case clientErr != nil:
		return fmt.Errorf("kafka producer: close client: %w", clientErr)
	}
	return nil
}

// Inner exposes the underlying AsyncProducer so use cases can publish
// messages once they are wired in later phases.
func (p *Producer) Inner() sarama.AsyncProducer {
	return p.inner
}
