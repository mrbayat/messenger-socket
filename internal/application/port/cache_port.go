package port

import "context"

// Cache is the application-side abstraction over the key-value cache layer.
// Phase 1 only exposes lifecycle methods; concrete read/write methods land
// alongside the use cases that need them.
type Cache interface {
	// HealthCheck pings the cache, honouring ctx for cancellation.
	HealthCheck(ctx context.Context) error

	// Close shuts down the client and releases pooled connections.
	Close() error
}
