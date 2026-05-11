package port

import "context"

// TopicHandler is the contract every Kafka-driven application
// service implements. The ConsumerRunner groups registered handlers
// by Group(), spins up one Sarama consumer-group session per
// distinct group, and routes each inbound message to the handler
// whose Topic() matches the message's topic.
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

	// Group returns the Kafka consumer-group id under which this
	// handler runs. Handlers sharing a group share one consumer
	// session subscribing to the union of their topics. Distinct
	// groups consume independently.
	Group() string

	// Handle processes a single Kafka message's value. Errors are
	// surfaced to the runner, which (per phase-current policy)
	// commits the offset and continues — see the runner's
	// commit-policy comment for the DLQ-deferred rationale.
	Handle(ctx context.Context, value []byte) error
}
