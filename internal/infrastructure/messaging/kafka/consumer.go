package kafka

import (
	"context"
	"fmt"
	"sync"

	"github.com/IBM/sarama"

	"github.com/matfa/api-gateway-websocket/internal/infrastructure/config"
)

// Consumer wraps sarama.ConsumerGroup and shares a sidecar sarama.Client
// used by HealthCheck. The actual consumption loop is wired in a later phase
// once topic handlers exist.
type Consumer struct {
	group  sarama.ConsumerGroup
	client sarama.Client

	mu     sync.Mutex
	closed bool
}

// NewConsumer constructs a consumer group with the configured group id and
// a sidecar sarama.Client for health probes. The returned cleanup is
// chained by Wire on partial-init failure.
func NewConsumer(cfg config.KafkaConfig) (*Consumer, func(), error) {
	saramaCfg := buildConfig(cfg)

	client, err := sarama.NewClient(cfg.Brokers, saramaCfg)
	if err != nil {
		return nil, nil, fmt.Errorf("kafka consumer: new client: %w", err)
	}

	group, err := sarama.NewConsumerGroupFromClient(cfg.ConsumerGroup, client)
	if err != nil {
		_ = client.Close()
		return nil, nil, fmt.Errorf("kafka consumer: new group: %w", err)
	}

	c := &Consumer{group: group, client: client}
	return c, func() { _ = c.Close() }, nil
}

// HealthCheck refreshes broker metadata.
func (c *Consumer) HealthCheck(_ context.Context) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return ErrConsumerClosed
	}
	return c.client.RefreshMetadata()
}

// Close stops the consumer group and closes the sidecar client. Safe to
// call multiple times.
func (c *Consumer) Close() error {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return nil
	}
	c.closed = true
	c.mu.Unlock()

	groupErr := c.group.Close()
	clientErr := c.client.Close()

	switch {
	case groupErr != nil:
		return fmt.Errorf("kafka consumer: close group: %w", groupErr)
	case clientErr != nil:
		return fmt.Errorf("kafka consumer: close client: %w", clientErr)
	}
	return nil
}

// Group exposes the underlying ConsumerGroup so use cases can run consume
// loops once handlers are wired in later phases.
func (c *Consumer) Group() sarama.ConsumerGroup {
	return c.group
}
