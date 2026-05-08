// Package adapter wires the Socket.IO Redis adapter from
// github.com/zishang520/socket.io-go-redis. This is the cluster-scaling
// substrate: an emit on instance A reaches sockets connected to instance
// B because both subscribe to a common Redis Pub/Sub channel set.
//
// Note: the adapter library uses go-redis/v9 for its Redis client. The
// Phase 1 cache adapter is locked to go-redis/v7 v7.4.1 by spec, so the
// two coexist as separate modules connecting to the same Redis instance
// with the same RedisConfig values. There is no protocol-level conflict.
package adapter

import (
	"context"
	"errors"
	"fmt"

	"github.com/redis/go-redis/v9"
	rediswrap "github.com/zishang520/socket.io-go-redis/types"
	socketioredis "github.com/zishang520/socket.io-go-redis/adapter"
	"github.com/zishang520/socket.io/v2/socket"

	"github.com/matfa/api-gateway-websocket/internal/infrastructure/config"
)

// RedisAdapter is the wrapper that owns the v9 client created exclusively
// for Socket.IO. It exposes the AdapterConstructor to be passed into the
// Socket.IO server options, and the v9 client lifecycle so it gets
// closed cleanly on shutdown.
type RedisAdapter struct {
	v9      *redis.Client
	wrapped *rediswrap.RedisClient
	builder *socketioredis.RedisAdapterBuilder
}

// New constructs the v9 Redis client from RedisConfig (same address /
// password / db used by the Phase 1 v7 client) and assembles the
// RedisAdapterBuilder. A simple PING verifies reachability so the
// startup health-check fails fast on misconfiguration.
func New(
	ctx context.Context,
	redisCfg config.RedisConfig,
	sioCfg config.SocketIOConfig,
) (*RedisAdapter, func(), error) {
	v9 := redis.NewClient(&redis.Options{
		Addr:         redisCfg.Addr,
		Password:     redisCfg.Password,
		DB:           redisCfg.DB,
		PoolSize:     redisCfg.PoolSize,
		MinIdleConns: redisCfg.MinIdleConns,
	})

	if err := v9.Ping(ctx).Err(); err != nil {
		_ = v9.Close()
		return nil, nil, fmt.Errorf("socketio adapter: ping: %w", err)
	}

	wrapped := rediswrap.NewRedisClient(ctx, v9)

	opts := socketioredis.DefaultRedisAdapterOptions()
	opts.SetKey(sioCfg.AdapterChannelPrefix)

	builder := &socketioredis.RedisAdapterBuilder{
		Redis: wrapped,
		Opts:  opts,
	}

	a := &RedisAdapter{v9: v9, wrapped: wrapped, builder: builder}
	return a, func() { _ = a.Close() }, nil
}

// Builder returns the AdapterConstructor to attach to ServerOptions.
func (a *RedisAdapter) Builder() socket.AdapterConstructor { return a.builder }

// HealthCheck pings the dedicated v9 Redis client.
func (a *RedisAdapter) HealthCheck(ctx context.Context) error {
	if a == nil || a.v9 == nil {
		return errors.New("socketio adapter: closed")
	}
	return a.v9.Ping(ctx).Err()
}

// Close releases the v9 client. Safe to call multiple times.
func (a *RedisAdapter) Close() error {
	if a == nil || a.v9 == nil {
		return nil
	}
	err := a.v9.Close()
	a.v9 = nil
	if err != nil {
		return fmt.Errorf("socketio adapter close: %w", err)
	}
	return nil
}
