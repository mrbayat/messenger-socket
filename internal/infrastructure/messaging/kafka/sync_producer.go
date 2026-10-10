package kafka

import (
	"context"
	"fmt"
	"sync"

	"github.com/IBM/sarama"
	"github.com/matfagroup/otelkit/kafkakit"

	"socket-gateway-service/internal/application/port"
	"socket-gateway-service/internal/infrastructure/config"
)

// SyncProducer is the synchronous, publish-confirmed Kafka producer.
// Intentionally separate from the existing AsyncProducer (Producer
// above) because some call sites need per-message publish
// confirmation — for example, the IDENTIFY cache-bootstrap path,
// where a silent drop would leave a user's cache cold until the
// next reconnect.
//
// Sarama's SyncProducer requires Producer.Return.Successes = true;
// the existing AsyncProducer disables that for fire-and-forget
// publishing. We can't share the same client because that flag is
// part of the Sarama config used when the client connects, so this
// wrapper owns its own client + producer pair.
//
// All other config (Idempotent, RequiredAcks=WaitForAll,
// MaxOpenRequests=1, Compression) is inherited from buildConfig
// via buildSyncProducerConfig below, so the two producers share
// security posture, retry policy, and durability guarantees.
type SyncProducer struct {
	inner  sarama.SyncProducer
	client sarama.Client

	mu     sync.Mutex
	closed bool
}

// NewSyncProducer constructs the sync producer. Returns a cleanup
// callback that Wire chains on partial-init failure (same shape as
// NewProducer / NewConsumer).
func NewSyncProducer(cfg config.KafkaConfig) (*SyncProducer, func(), error) {
	saramaCfg := buildSyncProducerConfig(cfg)

	client, err := sarama.NewClient(cfg.Brokers, saramaCfg)
	if err != nil {
		return nil, nil, fmt.Errorf("kafka sync producer: new client: %w", err)
	}

	prod, err := sarama.NewSyncProducerFromClient(client)
	if err != nil {
		_ = client.Close()
		return nil, nil, fmt.Errorf("kafka sync producer: new sync producer: %w", err)
	}

	p := &SyncProducer{inner: prod, client: client}
	return p, func() { _ = p.Close() }, nil
}

// BatchMessage is the port type, so SyncProducer satisfies
// port.KafkaBatchPublisher without a conversion on the hot path.
type BatchMessage = port.KafkaMessage

// Publish implements port.KafkaPublisher.
//
// The Kafka message key is aggregateID — that pins per-aggregate
// ordering on one partition while spreading distinct aggregates
// across partitions. No headers are attached; callers that need
// to carry correlation/tenant metadata encode it INTO the payload.
func (p *SyncProducer) Publish(ctx context.Context, topic, aggregateID string, payload []byte) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if p == nil || p.inner == nil {
		return ErrProducerClosed
	}

	out := &sarama.ProducerMessage{
		Topic: topic,
		Key:   sarama.StringEncoder(aggregateID),
		Value: sarama.ByteEncoder(payload),
	}
	ctx, span := kafkakit.StartProducerSpan(ctx, out)
	defer span.End()

	// SendMessage blocks until the broker has acknowledged (or
	// errored after configured retries). Honor ctx for cancellation
	// by checking before AND after — Sarama's SyncProducer doesn't
	// natively take a context, so we bracket the call.
	errc := make(chan error, 1)
	go func() {
		_, _, sendErr := p.inner.SendMessage(out)
		errc <- sendErr
	}()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case err := <-errc:
		if err != nil {
			return fmt.Errorf("kafka sync publish: %w", err)
		}
		return nil
	}
}

// PublishBatch sends msgs in one SyncProducer.SendMessages call and
// blocks until the broker has acknowledged the whole batch (or
// errored after configured retries). Empty msgs is a no-op.
//
// Used by the notification buffer to amortize Kafka round-trips.
// On failure Sarama may have delivered a prefix of the batch; the
// caller decides whether that is acceptable (notifications: yes).
func (p *SyncProducer) PublishBatch(ctx context.Context, msgs []BatchMessage) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if len(msgs) == 0 {
		return nil
	}
	if p == nil || p.inner == nil {
		return ErrProducerClosed
	}

	out := make([]*sarama.ProducerMessage, len(msgs))
	for i, m := range msgs {
		out[i] = &sarama.ProducerMessage{
			Topic: m.Topic,
			Key:   sarama.StringEncoder(m.AggregateID),
			Value: sarama.ByteEncoder(m.Payload),
		}
	}

	errc := make(chan error, 1)
	go func() {
		errc <- p.inner.SendMessages(out)
	}()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case err := <-errc:
		if err != nil {
			return fmt.Errorf("kafka sync publish batch (%d): %w", len(msgs), err)
		}
		return nil
	}
}

// HealthCheck refreshes broker metadata. Cheap probe used by the
// app's health endpoint.
func (p *SyncProducer) HealthCheck(_ context.Context) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return ErrProducerClosed
	}
	return p.client.RefreshMetadata()
}

// Close flushes pending messages and tears the producer down. Safe
// to call multiple times.
func (p *SyncProducer) Close() error {
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return nil
	}
	p.closed = true
	p.mu.Unlock()

	prodErr := p.inner.Close()
	clientErr := p.client.Close()

	switch {
	case prodErr != nil:
		return fmt.Errorf("kafka sync producer: close: %w", prodErr)
	case clientErr != nil:
		return fmt.Errorf("kafka sync producer: close client: %w", clientErr)
	}
	return nil
}

// buildSyncProducerConfig returns a Sarama config tuned for the
// sync producer. Identical to buildConfig except for the one
// invariant SyncProducer requires: Return.Successes = true. Every
// safety setting (Idempotent, RequiredAcks=WaitForAll,
// MaxOpenRequests=1) is inherited unchanged.
func buildSyncProducerConfig(cfg config.KafkaConfig) *sarama.Config {
	c := buildConfig(cfg)
	c.Producer.Return.Successes = true
	return c
}

var (
	_ port.KafkaPublisher      = (*SyncProducer)(nil)
	_ port.KafkaBatchPublisher = (*SyncProducer)(nil)
)
