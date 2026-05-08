package port

import "context"

// Cache is the application-side abstraction over the key-value cache layer.
//
// Phase 8 adds the read surface (Get) — write methods land in a later
// phase when data-producing flows are wired up. Get separates "clean
// miss" from "backend error" via the found bool so callers can apply
// graceful-degradation policies (e.g. cache-first read) without parsing
// driver sentinels.
type Cache interface {
	// HealthCheck pings the cache, honouring ctx for cancellation.
	HealthCheck(ctx context.Context) error

	// Close shuts down the client and releases pooled connections.
	Close() error

	// Get returns the bytes stored at key. found is false on a clean
	// miss with err==nil. A non-nil err indicates a transport-level
	// failure (connection refused, timeout, ...) and the caller should
	// decide whether to fall through, retry, or fail the request.
	Get(ctx context.Context, key string) (value []byte, found bool, err error)
}
