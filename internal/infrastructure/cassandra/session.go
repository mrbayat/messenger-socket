package cassandra

import (
	"context"
	"errors"
	"fmt"

	"github.com/gocql/gocql"

	"socket-gateway-service/internal/infrastructure/config"
)

// ErrClientClosed is returned by Session() / HealthCheck after Close.
// Mirrors the cache/redis adapter's ErrClientClosed pattern.
var ErrClientClosed = errors.New("cassandra: client closed")

// Client wraps the gocql session with the lifecycle methods the rest
// of the project expects from an infrastructure adapter:
//
//   - Session() — accessor handed to future repositories
//   - HealthCheck(ctx) — periodic / startup liveness probe
//   - Close() — idempotent shutdown
//
// Session method returns the underlying *gocql.Session unwrapped so
// future repository implementations can use gocql's query API
// directly. No QueryBuilder/Repository abstraction is introduced
// here — that's a future phase's concern.
type Client struct {
	session *gocql.Session
}

// New constructs the cluster, opens the session, and verifies the
// connection with a trivial system.local probe. Fails-fast on any
// step — surfacing misconfiguration or an unreachable cluster at
// startup rather than at the first query.
//
// Mirrors cache/redis.New + persistence/postgres.New: returns a
// cleanup callable that Wire chains into the partial-init rollback.
//
// Does NOT log internally — matches the project convention where
// infra adapters return errors and main.go's startup banner /
// stderr fallbacks handle the user-visible signal. Sensitive
// fields (username, password, TLS key paths) never flow into any
// string formatter on this code path.
func New(ctx context.Context, cfg config.CassandraConfig) (*Client, func(), error) {
	// Ensure the keyspace exists before opening the main session.
	// Idempotent (CREATE KEYSPACE IF NOT EXISTS): if it already
	// exists, this is a no-op and the pre-existing replication
	// settings are preserved. Replication factor + strategy only
	// take effect on fresh creation.
	if err := ensureKeyspace(ctx, cfg); err != nil {
		return nil, nil, err
	}

	cluster, err := BuildCluster(cfg)
	if err != nil {
		return nil, nil, err
	}

	session, err := cluster.CreateSession()
	if err != nil {
		return nil, nil, fmt.Errorf("cassandra: create session: %w", err)
	}

	c := &Client{session: session}

	// Startup connectivity probe — fail-fast. CreateSession sometimes
	// returns a session that hasn't actually connected to a live host
	// yet; an early probe surfaces the problem now, not at the first
	// query from a feature handler.
	if err := c.HealthCheck(ctx); err != nil {
		_ = c.Close()
		return nil, nil, fmt.Errorf("cassandra: startup health check: %w", err)
	}

	return c, func() { _ = c.Close() }, nil
}

// Session returns the underlying gocql session for future
// repositories. Returns nil after Close — callers should not retain
// the pointer across the shutdown boundary.
func (c *Client) Session() *gocql.Session {
	return c.session
}

// HealthCheck runs a connectivity-only query against system.local
// (built into every Cassandra/ScyllaDB node; does not depend on app
// keyspace state). Honours the caller's context for cancellation
// and per-call timeout.
//
// Same shape as redis.HealthCheck / postgres.HealthCheck so the
// app's healthCheckAll loop can call it uniformly.
func (c *Client) HealthCheck(ctx context.Context) error {
	if c.session == nil || c.session.Closed() {
		return ErrClientClosed
	}
	iter := c.session.Query("SELECT now() FROM system.local").WithContext(ctx).Iter()
	return iter.Close()
}

// Close releases the session and its underlying connection pool.
// Idempotent: subsequent calls are no-ops. Safe to call from both
// the Wire-returned cleanup callable AND the app's shutdown
// coordinator (both invoke it; the second call is a no-op).
//
// gocql.Session.Close has no error return; the method signature
// here returns error to match the project's adapter convention
// (redis.Close, kafka producer Close, etc.) so the app shutdown
// coordinator's `if err := X.Close(); err != nil` shape works
// uniformly.
func (c *Client) Close() error {
	if c.session == nil || c.session.Closed() {
		return nil
	}
	c.session.Close()
	return nil
}
