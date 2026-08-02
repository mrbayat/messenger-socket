package useronlinedevices_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"socket-gateway-service/internal/application/cache/keys"
	"socket-gateway-service/internal/application/port"
	"socket-gateway-service/internal/application/service/useronlinedevices"
)

type noopCache struct{}

func (noopCache) HealthCheck(context.Context) error                           { return nil }
func (noopCache) Close() error                                                { return nil }
func (noopCache) Get(context.Context, string) ([]byte, bool, error)           { return nil, false, nil }
func (noopCache) Set(context.Context, string, []byte, time.Duration) error    { return nil }
func (noopCache) Delete(context.Context, string) error                        { return nil }
func (noopCache) Expire(context.Context, string, time.Duration) (bool, error) { return false, nil }
func (noopCache) IncrBatch(context.Context, []string) error                   { return nil }
func (noopCache) Incr(context.Context, string) (int64, error)                 { return 0, nil }
func (noopCache) IncrBatchValues(context.Context, []string) ([]int64, error)  { return nil, nil }
func (noopCache) SetCardinality(context.Context, string) (int64, error)       { return 0, nil }
func (noopCache) SetCardinalityMany(context.Context, []string) (map[string]int64, error) {
	return map[string]int64{}, nil
}
func (noopCache) GetMany(context.Context, []string) (map[string][]byte, error) {
	return map[string][]byte{}, nil
}
func (noopCache) SMembers(context.Context, string) ([]string, error)          { return nil, nil }
func (noopCache) SMembersBatch(context.Context, []string) ([][]string, error) { return nil, nil }
func (noopCache) MGet(context.Context, []string) ([][]byte, error)            { return nil, nil }
func (noopCache) HGetAll(context.Context, string) (map[string]string, error) {
	return map[string]string{}, nil
}
func (noopCache) HSetWithExpire(context.Context, string, string, string, time.Duration) error {
	return nil
}
func (noopCache) HDel(context.Context, string, ...string) error           { return nil }
func (noopCache) HExists(context.Context, string, string) (bool, error)   { return false, nil }
func (noopCache) SIsMember(context.Context, string, string) (bool, error) { return false, nil }
func (noopCache) SAddWithExpireBatch(context.Context, []port.SAddItem, time.Duration) error {
	return nil
}
func (noopCache) SAdd(context.Context, string, ...string) error              { return nil }
func (noopCache) SRem(context.Context, string, ...string) error              { return nil }
func (noopCache) ExpireBatch(context.Context, []string, time.Duration) error { return nil }
func (noopCache) Eval(context.Context, string, []string, []any) (int64, error) {
	return 0, nil
}
func (noopCache) EvalInt64s(context.Context, string, []string, []any) ([]int64, error) {
	return nil, nil
}
func (noopCache) Exists(context.Context, string) (bool, error) { return false, nil }
func (noopCache) SetNX(context.Context, string, []byte, time.Duration) (bool, error) {
	return false, nil
}

type stubCache struct {
	noopCache
	saddFn   func(ctx context.Context, items []port.SAddItem, ttl time.Duration) error
	sremFn   func(ctx context.Context, key string, members ...string) error
	smemFn   func(ctx context.Context, key string) ([]string, error)
	scardFn  func(ctx context.Context, key string) (int64, error)
}

func (c *stubCache) SAddWithExpireBatch(ctx context.Context, items []port.SAddItem, ttl time.Duration) error {
	if c.saddFn != nil {
		return c.saddFn(ctx, items, ttl)
	}
	return nil
}
func (c *stubCache) SRem(ctx context.Context, key string, members ...string) error {
	if c.sremFn != nil {
		return c.sremFn(ctx, key, members...)
	}
	return nil
}
func (c *stubCache) SMembers(ctx context.Context, key string) ([]string, error) {
	if c.smemFn != nil {
		return c.smemFn(ctx, key)
	}
	return nil, nil
}
func (c *stubCache) SetCardinality(ctx context.Context, key string) (int64, error) {
	if c.scardFn != nil {
		return c.scardFn(ctx, key)
	}
	return 0, nil
}

func TestAddDevice_EmptyIDs_NoOp(t *testing.T) {
	cache := &stubCache{saddFn: func(context.Context, []port.SAddItem, time.Duration) error {
		t.Fatal("should not touch cache")
		return nil
	}}
	svc := useronlinedevices.NewService(cache)
	require.NoError(t, svc.AddDevice(context.Background(), "", "d"))
	require.NoError(t, svc.AddDevice(context.Background(), "u", ""))
}

func TestAddDevice_WritesSETWithTTL(t *testing.T) {
	cache := &stubCache{saddFn: func(_ context.Context, items []port.SAddItem, ttl time.Duration) error {
		require.Len(t, items, 1)
		assert.Equal(t, keys.UserOnlineDevices("u1"), items[0].Key)
		assert.Equal(t, []string{"d1"}, items[0].Members)
		assert.Equal(t, time.Hour, ttl)
		return nil
	}}
	require.NoError(t, useronlinedevices.NewService(cache).AddDevice(context.Background(), "u1", "d1"))
}

func TestAddDevice_CacheError_Propagates(t *testing.T) {
	boom := errors.New("redis")
	cache := &stubCache{saddFn: func(context.Context, []port.SAddItem, time.Duration) error { return boom }}
	err := useronlinedevices.NewService(cache).AddDevice(context.Background(), "u", "d")
	assert.ErrorIs(t, err, boom)
}

func TestRemoveDevice_Empty_NoOp(t *testing.T) {
	cache := &stubCache{sremFn: func(context.Context, string, ...string) error {
		t.Fatal("no cache")
		return nil
	}}
	svc := useronlinedevices.NewService(cache)
	require.NoError(t, svc.RemoveDevice(context.Background(), "", "d"))
	require.NoError(t, svc.RemoveDevice(context.Background(), "u", ""))
}

func TestRemoveDevice_CallsSRem(t *testing.T) {
	cache := &stubCache{sremFn: func(_ context.Context, key string, members ...string) error {
		assert.Equal(t, keys.UserOnlineDevices("u1"), key)
		assert.Equal(t, []string{"d1"}, members)
		return nil
	}}
	require.NoError(t, useronlinedevices.NewService(cache).RemoveDevice(context.Background(), "u1", "d1"))
}

func TestGetDevices_EmptyUser_ReturnsNil(t *testing.T) {
	got, err := useronlinedevices.NewService(&stubCache{}).GetDevices(context.Background(), "")
	require.NoError(t, err)
	assert.Nil(t, got)
}

func TestGetDevices_ReturnsMembers(t *testing.T) {
	cache := &stubCache{smemFn: func(_ context.Context, key string) ([]string, error) {
		assert.Equal(t, keys.UserOnlineDevices("u1"), key)
		return []string{"d1", "d2"}, nil
	}}
	got, err := useronlinedevices.NewService(cache).GetDevices(context.Background(), "u1")
	require.NoError(t, err)
	assert.Equal(t, []string{"d1", "d2"}, got)
}

func TestIsOnline_AndCountDevices(t *testing.T) {
	cache := &stubCache{scardFn: func(_ context.Context, key string) (int64, error) {
		assert.Equal(t, keys.UserOnlineDevices("u1"), key)
		return 2, nil
	}}
	svc := useronlinedevices.NewService(cache)
	count, err := svc.CountDevices(context.Background(), "u1")
	require.NoError(t, err)
	assert.Equal(t, int64(2), count)

	online, err := svc.IsOnline(context.Background(), "u1")
	require.NoError(t, err)
	assert.True(t, online)
}

func TestIsOnline_ZeroCount_Offline(t *testing.T) {
	svc := useronlinedevices.NewService(&stubCache{})
	online, err := svc.IsOnline(context.Background(), "u1")
	require.NoError(t, err)
	assert.False(t, online)
}

func TestCountDevices_EmptyUser_ReturnsZero(t *testing.T) {
	count, err := useronlinedevices.NewService(&stubCache{}).CountDevices(context.Background(), "")
	require.NoError(t, err)
	assert.Equal(t, int64(0), count)
}
