package redis

import (
	"context"
	"fmt"

	goredis "github.com/go-redis/redis/v7"

	"github.com/matfa/api-gateway-websocket/internal/infrastructure/config"
)

// Client is a thin wrapper around *goredis.Client that satisfies the
// application's Cache port. Use Inner to access the raw client from
// adapters that need it.
type Client struct {
	inner *goredis.Client
}

// New constructs a pool-tuned redis client and pings the server so callers
// fail fast on misconfiguration or unreachable hosts. The returned cleanup
// closes the client and is chained by Wire on partial-init failure.
func New(ctx context.Context, cfg config.RedisConfig) (*Client, func(), error) {
	inner := goredis.NewClient(&goredis.Options{
		Addr:         cfg.Addr,
		Password:     cfg.Password,
		DB:           cfg.DB,
		PoolSize:     cfg.PoolSize,
		MinIdleConns: cfg.MinIdleConns,
	})

	if err := inner.WithContext(ctx).Ping().Err(); err != nil {
		_ = inner.Close()
		return nil, nil, fmt.Errorf("redis: ping: %w", err)
	}

	c := &Client{inner: inner}
	return c, func() { _ = c.Close() }, nil
}

// HealthCheck pings the server, honouring ctx for cancellation.
func (c *Client) HealthCheck(ctx context.Context) error {
	if c.inner == nil {
		return ErrClientClosed
	}
	return c.inner.WithContext(ctx).Ping().Err()
}

// Get fetches the bytes stored at key. found is false on a clean miss
// (Redis nil reply) with err==nil so callers can branch on hit/miss
// without importing the go-redis sentinel. Network/protocol errors
// surface via err.
func (c *Client) Get(ctx context.Context, key string) ([]byte, bool, error) {
	if c.inner == nil {
		return nil, false, ErrClientClosed
	}
	b, err := c.inner.WithContext(ctx).Get(key).Bytes()
	if err != nil {
		if err == goredis.Nil {
			return nil, false, nil
		}
		return nil, false, err
	}
	return b, true, nil
}

// Close releases pooled connections. Safe to call multiple times.
func (c *Client) Close() error {
	if c.inner == nil {
		return nil
	}
	err := c.inner.Close()
	c.inner = nil
	return err
}

// Inner returns the underlying go-redis client for adapters that need
// command-level access. Returns nil after Close.
func (c *Client) Inner() *goredis.Client {
	return c.inner
}
