package port

import "context"

// PubSubMessage is one inbound message from the Pub/Sub backend.
type PubSubMessage struct {
	Channel string
	Payload []byte
}

// PubSub abstracts the underlying Pub/Sub transport (Redis today, possibly
// NATS or Kafka in a later phase). Subscriptions are tracked per channel
// and survive transport reconnects — callers should not need to
// re-subscribe on their own when the backend disconnects.
type PubSub interface {
	// Publish sends payload to channel. Implementations may buffer briefly
	// but must respect ctx cancellation.
	Publish(ctx context.Context, channel string, payload []byte) error

	// Subscribe registers interest in channel. Idempotent — subscribing to
	// the same channel twice has no extra effect.
	Subscribe(channel string) error

	// Unsubscribe drops interest in channel.
	Unsubscribe(channel string) error

	// Messages returns the channel of inbound messages from every
	// subscribed Pub/Sub channel. The chan is closed by Close.
	Messages() <-chan PubSubMessage

	// HealthCheck verifies the Pub/Sub backend is reachable.
	HealthCheck(ctx context.Context) error

	// Close terminates all subscriptions and closes Messages().
	Close() error
}
