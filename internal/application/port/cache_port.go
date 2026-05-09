package port

import (
	"context"
	"time"
)

// Cache is the application-side abstraction over the key-value cache layer.
//
// The driver type (go-redis) never crosses this boundary; sentinel
// values like redis.Nil are handled inside the adapter and surfaced
// through the typed multi-return shape (e.g. Get's `found` bool).
type Cache interface {
	// HealthCheck pings the cache, honouring ctx for cancellation.
	HealthCheck(ctx context.Context) error

	// Close shuts down the client and releases pooled connections.
	Close() error

	// Get returns the bytes stored at key. found is false on a clean
	// miss with err==nil. A non-nil err indicates a transport-level
	// failure.
	Get(ctx context.Context, key string) (value []byte, found bool, err error)

	// Set writes value under key. ttl > 0 sets a per-key TTL; ttl == 0
	// stores the value without expiry (matches Redis semantics).
	Set(ctx context.Context, key string, value []byte, ttl time.Duration) error

	// Delete removes key. Idempotent: deleting a missing key is not an
	// error.
	Delete(ctx context.Context, key string) error

	// Expire updates the TTL on an existing key. Returns existed=true if
	// the key was present (and the TTL was applied), false otherwise —
	// callers use the bool to distinguish "session refreshed" from
	// "session expired before refresh arrived" without a second
	// round-trip.
	Expire(ctx context.Context, key string, ttl time.Duration) (existed bool, err error)

	// IncrBatch issues an INCR on every key in a single network
	// round-trip via the cache backend's pipeline primitive.
	// Implementations must NOT issue one round-trip per key.
	//
	// Empty keys is a no-op (returns nil without contacting the backend).
	// Per-key INCR results are intentionally discarded: the hot
	// "increment unread on new message" path doesn't need them.
	IncrBatch(ctx context.Context, keys []string) error

	// SetCardinality returns the number of members in the SET stored
	// at key (Redis SCARD). Returns 0 with err==nil for a missing key
	// — that matches Redis semantics and lets callers branch on
	// "online devices" without a separate exists-check round-trip.
	SetCardinality(ctx context.Context, key string) (int64, error)

	// SMembers returns every member of the SET stored at key. Missing
	// key returns an empty slice with err==nil. Single round-trip.
	SMembers(ctx context.Context, key string) ([]string, error)

	// SMembersBatch returns the members of every SET in keys via a
	// single network round-trip (pipelined SMEMBERS). The result is
	// positional: out[i] corresponds to keys[i]. Empty keys input
	// returns nil, nil.
	//
	// Implementations must NOT issue one round-trip per key.
	SMembersBatch(ctx context.Context, keys []string) ([][]string, error)

	// MGet reads multiple keys in a single network round-trip
	// (Redis MGET). The result is positional: out[i] is the value at
	// keys[i], or nil for a missing key. Empty keys input returns
	// nil, nil.
	//
	// Use this over SMembersBatch when the values are scalar bytes
	// (JSON blobs, counters, etc.) rather than SETs.
	MGet(ctx context.Context, keys []string) ([][]byte, error)
}
