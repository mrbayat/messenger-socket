package kafka

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"

	"github.com/IBM/sarama"

	"github.com/matfa/api-gateway-websocket/internal/domain/outbox"
	"github.com/matfa/api-gateway-websocket/internal/infrastructure/config"
)

// SyncProducer is the sync-producer wrapper used by the outbox
// processor. It is intentionally separate from the existing
// AsyncProducer (Producer above) because the outbox needs
// per-message publish confirmation — the surrounding SQL
// transaction must not commit until the broker has acknowledged.
//
// Sarama's SyncProducer requires Producer.Return.Successes = true;
// the existing AsyncProducer disables that for fire-and-forget
// publishing. We can't share the same client because that flag is
// part of the Sarama config used when the client connects, so this
// wrapper owns its own client + producer pair.
//
// All other config (Idempotent, RequiredAcks=WaitForAll,
// MaxOpenRequests=1, Compression) is inherited from buildConfig
// via buildOutboxConfig below, so the two producers share security
// posture, retry policy, and durability guarantees.
type SyncProducer struct {
	inner  sarama.SyncProducer
	client sarama.Client

	mu     sync.Mutex
	closed bool
}

// NewSyncProducer constructs the outbox-side producer. Returns a
// cleanup callback that Wire chains on partial-init failure (same
// shape as NewProducer / NewConsumer).
func NewSyncProducer(cfg config.KafkaConfig) (*SyncProducer, func(), error) {
	saramaCfg := buildOutboxConfig(cfg)

	client, err := sarama.NewClient(cfg.Brokers, saramaCfg)
	if err != nil {
		return nil, nil, fmt.Errorf("kafka outbox producer: new client: %w", err)
	}

	prod, err := sarama.NewSyncProducerFromClient(client)
	if err != nil {
		_ = client.Close()
		return nil, nil, fmt.Errorf("kafka outbox producer: new sync producer: %w", err)
	}

	p := &SyncProducer{inner: prod, client: client}
	return p, func() { _ = p.Close() }, nil
}

// Publish implements port.OutboxPublisher.
//
// The Kafka message key is msg.AggregateID — that pins per-aggregate
// ordering on one partition while spreading distinct aggregates
// across partitions. The outbox row's id rides as an
// "x-outbox-id" header so downstream consumers can deduplicate
// deterministically (closing the at-least-once gap documented in
// docs/outbox-processor.md section 1.5, Scenario B).
//
// Custom headers attached to the row via the headers JSONB column
// (e.g., correlation-id, tenant-id) are merged on top so producers
// can carry arbitrary metadata through the gateway without code
// changes here. msg.Headers MAY be a JSON-encoded map[string]string
// or empty / null.
func (p *SyncProducer) Publish(ctx context.Context, msg outbox.Message) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if p == nil || p.inner == nil {
		return ErrProducerClosed
	}

	headers := []sarama.RecordHeader{
		{Key: []byte("x-outbox-id"), Value: []byte(msg.ID.String())},
	}
	if extra, err := decodeHeaders(msg.Headers); err == nil {
		for k, v := range extra {
			if k == "" {
				continue
			}
			headers = append(headers, sarama.RecordHeader{Key: []byte(k), Value: []byte(v)})
		}
	}

	out := &sarama.ProducerMessage{
		Topic:   msg.Topic,
		Key:     sarama.StringEncoder(msg.AggregateID),
		Value:   sarama.ByteEncoder(msg.Payload),
		Headers: headers,
	}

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
			return fmt.Errorf("kafka outbox publish: %w", err)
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
		return fmt.Errorf("kafka outbox producer: close: %w", prodErr)
	case clientErr != nil:
		return fmt.Errorf("kafka outbox producer: close client: %w", clientErr)
	}
	return nil
}

// buildOutboxConfig returns a Sarama config tuned for the outbox
// producer. It is identical to buildConfig except for the one
// invariant SyncProducer requires: Return.Successes = true. Every
// safety setting (Idempotent, RequiredAcks=WaitForAll,
// MaxOpenRequests=1) is inherited unchanged.
func buildOutboxConfig(cfg config.KafkaConfig) *sarama.Config {
	c := buildConfig(cfg)
	c.Producer.Return.Successes = true
	return c
}

// decodeHeaders parses the outbox row's `headers` JSONB column.
// Empty / null inputs return an empty map cleanly. Non-string
// values are skipped silently — the wire contract is map<str, str>.
func decodeHeaders(raw []byte) (map[string]string, error) {
	if len(raw) == 0 {
		return nil, nil
	}
	var m map[string]string
	if err := json.Unmarshal(raw, &m); err != nil {
		return nil, err
	}
	return m, nil
}
