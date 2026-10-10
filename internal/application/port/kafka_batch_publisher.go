package port

import "context"

// KafkaMessage is one record for KafkaBatchPublisher. AggregateID
// becomes the Kafka key, exactly as in KafkaPublisher.Publish.
type KafkaMessage struct {
	Topic       string
	AggregateID string
	Payload     []byte
}

// KafkaBatchPublisher sends several records in one broker round-trip
// and blocks until all are acknowledged or one fails.
//
// The batch is not atomic. On error some records may already be on
// the broker. Callers must only batch records that are safe to send
// again.
type KafkaBatchPublisher interface {
	PublishBatch(ctx context.Context, msgs []KafkaMessage) error
}
