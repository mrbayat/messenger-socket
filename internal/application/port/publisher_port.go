package port

import "context"

// Publisher is the application-side abstraction over a fire-and-forget
// outbound message bus (core NATS publish). Distinct from KafkaPublisher,
// which is synchronous and partition-key aware.
//
// Implementations live in the infrastructure layer; this port must stay
// free of bus-specific types.
type Publisher interface {
	// Publish sends data to subject. Honours ctx cancellation when the
	// underlying transport supports it; returns a non-nil error on
	// transport failure or after Close.
	Publish(ctx context.Context, subject string, data []byte) error
}
