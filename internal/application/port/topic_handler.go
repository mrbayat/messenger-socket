package port

import "context"

// TopicHandler is the contract every Kafka-driven application
// service implements. The ConsumerRunner opens ONE Sarama
// consumer-group session under the single consumer-group id
// configured via KAFKA_CONSUMER_GROUP, subscribes to the union of
// every registered handler's Topic(), and routes each inbound
// message to the handler whose Topic() matches the message's
// topic.
//
// Per-handler consumer-group selection is intentionally NOT part
// of this interface — every handler shares one group, sourced from
// config. This matches the typical "one service, one consumer
// group" deployment shape and removes the bookkeeping of distinct
// per-handler group ids. If a future requirement needs per-handler
// groups (e.g., to isolate slow handlers from fast ones in their
// own rebalance lane), reintroduce a Group() method then.
//
// Onion deviation note: a literal reading of the framework spec
// passes *sarama.ConsumerMessage into Handle. That would drag a
// concrete Sarama (infrastructure) type into an application-layer
// port, which the same spec also forbids elsewhere. We resolve the
// tension by passing the message Value as raw []byte — the only
// thing the first consumer needs, and the natural input to
// DecodeEnvelope. When a future handler genuinely needs partition /
// offset / headers, introduce a thin domain ConsumedMessage struct
// then; do not add it speculatively now.
type TopicHandler interface {
	// Topic returns the Kafka topic this handler consumes. One
	// handler per topic; the runner routes by topic name.
	Topic() string

	// Handle processes a single Kafka message's value. Errors are
	// surfaced to the runner, which (per phase-current policy)
	// commits the offset and continues — see the runner's
	// commit-policy comment for the DLQ-deferred rationale.
	Handle(ctx context.Context, value []byte) error
}
