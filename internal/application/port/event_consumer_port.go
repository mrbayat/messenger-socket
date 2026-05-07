package port

import "context"

// EventConsumer is the application-side abstraction over the inbound message
// bus. Kept narrow per ISP — consumers of this port only need to consume,
// not publish.
type EventConsumer interface {
	// HealthCheck verifies broker connectivity, honouring ctx for cancellation.
	HealthCheck(ctx context.Context) error

	// Close stops consumption and releases broker connections.
	Close() error
}
