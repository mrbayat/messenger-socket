// Package port defines the interfaces (driven ports) that the application
// layer needs from the outside world. Concrete implementations live under
// internal/infrastructure and are injected via Wire.
package port

import "context"

// Database is the application-side abstraction over the relational store.
// Phase 1 only exposes lifecycle methods; query methods will be added when
// repositories arrive.
type Database interface {
	// HealthCheck verifies the database is reachable, honouring ctx for
	// cancellation and deadlines.
	HealthCheck(ctx context.Context) error

	// Close releases the underlying connection pool. It blocks until in-flight
	// queries complete or are aborted.
	Close()
}
