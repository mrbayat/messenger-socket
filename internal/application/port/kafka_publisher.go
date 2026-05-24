package port

import "context"

// KafkaPublisher is the application-side abstraction over a
// synchronous, publish-confirmed Kafka producer. Used by services
// that need to know the broker accepted the message before they
// move on (e.g., the IDENTIFY cache-bootstrap path, where a silent
// drop would leave a user's cache cold until the next reconnect).
//
// The infrastructure implementation (kafka.SyncProducer) wraps a
// Sarama SyncProducer configured with Idempotent=true,
// RequiredAcks=WaitForAll, Return.Successes=true — i.e., the
// strongest single-producer durability posture Sarama offers.
// Callers do not see those knobs; they see Publish-or-error.
//
// Distinct from EventPublisher (the AsyncProducer wrapper) which
// is fire-and-forget. Mixing the two on a single business call
// would be a category error: the right one to use depends on
// whether the caller's correctness depends on broker acknowledgment.
type KafkaPublisher interface {
	// Publish sends one message to Kafka and blocks until the broker
	// has acknowledged it. Returns nil on success; non-nil on any
	// transport error, broker error, or context cancellation.
	//
	// topic is the destination Kafka topic.
	//
	// aggregateID becomes the message key — pins per-aggregate
	// ordering on one partition while spreading distinct aggregates
	// across partitions for parallel consumption. Required (empty
	// string falls back to round-robin partitioning, which loses
	// per-key ordering; callers that care about ordering MUST
	// supply it).
	//
	// payload is the verbatim message body — bytes go to Kafka
	// unchanged; encoding/marshaling is the caller's responsibility.
	Publish(ctx context.Context, topic, aggregateID string, payload []byte) error
}
