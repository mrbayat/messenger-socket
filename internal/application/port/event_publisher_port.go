package port

import "context"

// EventPublisher is the application-side abstraction over the outbound
// message bus. Kept narrow per ISP — consumers of this port only need to
// publish, not consume.
type EventPublisher interface {
	// HealthCheck verifies broker connectivity, honouring ctx for cancellation.
	HealthCheck(ctx context.Context) error

	// Close flushes any in-flight messages and releases broker connections.
	Close() error
}
