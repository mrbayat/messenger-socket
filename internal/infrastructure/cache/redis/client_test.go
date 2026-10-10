package redis

import (
	"context"
	"io"
	"net"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"socket-gateway-service/internal/infrastructure/config"
)

func TestOptions_MapsConfig(t *testing.T) {
	got := Options(config.RedisConfig{
		Addr:         "h:1",
		Password:     "p",
		DB:           2,
		PoolSize:     30,
		MinIdleConns: 3,
		DialTimeout:  2 * time.Second,
		ReadTimeout:  500 * time.Millisecond,
		WriteTimeout: 400 * time.Millisecond,
		PoolTimeout:  time.Second,
	})

	assert.Equal(t, "h:1", got.Addr)
	assert.Equal(t, "p", got.Password)
	assert.Equal(t, 2, got.DB)
	assert.Equal(t, 30, got.PoolSize)
	assert.Equal(t, 3, got.MinIdleConns)
	assert.Equal(t, 2*time.Second, got.DialTimeout)
	assert.Equal(t, 500*time.Millisecond, got.ReadTimeout)
	assert.Equal(t, 400*time.Millisecond, got.WriteTimeout)
	assert.Equal(t, time.Second, got.PoolTimeout)
	assert.True(t, got.ContextTimeoutEnabled)
}

// silentServer accepts connections and reads forever without replying,
// so every command blocks until a deadline fires.
func silentServer(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { _ = ln.Close() })
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go func() { _, _ = io.Copy(io.Discard, c) }()
		}
	}()
	return ln.Addr().String()
}

func TestOptions_CtxDeadlineBoundsCommand(t *testing.T) {
	c := redis.NewClient(Options(config.RedisConfig{
		Addr:        silentServer(t),
		PoolSize:    1,
		ReadTimeout: 10 * time.Second,
	}))
	t.Cleanup(func() { _ = c.Close() })

	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	start := time.Now()
	err := c.Get(ctx, "k").Err()

	require.Error(t, err)
	assert.Less(t, time.Since(start), 2*time.Second)
}

func TestOptions_ReadTimeoutBoundsCommand(t *testing.T) {
	c := redis.NewClient(Options(config.RedisConfig{
		Addr:        silentServer(t),
		PoolSize:    1,
		ReadTimeout: 100 * time.Millisecond,
	}))
	t.Cleanup(func() { _ = c.Close() })

	start := time.Now()
	err := c.Get(context.Background(), "k").Err()

	require.Error(t, err)
	assert.Less(t, time.Since(start), 2*time.Second)
}
