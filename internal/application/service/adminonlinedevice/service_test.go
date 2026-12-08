package adminonlinedevice_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"socket-gateway-service/internal/application/cache/keys"
	"socket-gateway-service/internal/application/port"
	"socket-gateway-service/internal/application/service/adminonlinedevice"
)

type stubCache struct {
	port.Cache
	getFn     func(ctx context.Context, key string) ([]byte, bool, error)
	getManyFn func(ctx context.Context, ks []string) (map[string][]byte, error)
}

func (c *stubCache) Get(ctx context.Context, key string) ([]byte, bool, error) {
	if c.getFn != nil {
		return c.getFn(ctx, key)
	}
	return nil, false, nil
}

func (c *stubCache) GetMany(ctx context.Context, ks []string) (map[string][]byte, error) {
	if c.getManyFn != nil {
		return c.getManyFn(ctx, ks)
	}
	return map[string][]byte{}, nil
}

func (c *stubCache) HealthCheck(context.Context) error                           { return nil }
func (c *stubCache) Close() error                                                { return nil }
func (c *stubCache) Set(context.Context, string, []byte, time.Duration) error    { return nil }
func (c *stubCache) Delete(context.Context, string) error                        { return nil }
func (c *stubCache) Expire(context.Context, string, time.Duration) (bool, error) { return false, nil }
func (c *stubCache) SetCardinalityMany(context.Context, []string) (map[string]int64, error) {
	return map[string]int64{}, nil
}
func (c *stubCache) SMembers(context.Context, string) ([]string, error)          { return nil, nil }
func (c *stubCache) SMembersBatch(context.Context, []string) ([][]string, error) { return nil, nil }
func (c *stubCache) MGet(context.Context, []string) ([][]byte, error)            { return nil, nil }
func (c *stubCache) HGetAll(context.Context, string) (map[string]string, error) {
	return map[string]string{}, nil
}
func (c *stubCache) HSetWithExpire(context.Context, string, string, string, time.Duration) error {
	return nil
}
func (c *stubCache) HDel(context.Context, string, ...string) error           { return nil }
func (c *stubCache) HExists(context.Context, string, string) (bool, error)   { return false, nil }
func (c *stubCache) SIsMember(context.Context, string, string) (bool, error) { return false, nil }
func (c *stubCache) SAddWithExpireBatch(context.Context, []port.SAddItem, time.Duration) error {
	return nil
}
func (c *stubCache) SAdd(context.Context, string, ...string) error              { return nil }
func (c *stubCache) SRem(context.Context, string, ...string) error              { return nil }
func (c *stubCache) ExpireBatch(context.Context, []string, time.Duration) error { return nil }
func (c *stubCache) Eval(context.Context, string, []string, []any) (int64, error) {
	return 0, nil
}
func (c *stubCache) EvalBatch(context.Context, string, []port.EvalCall) ([]port.EvalResult, error) {
	return nil, nil
}
func (c *stubCache) Exists(context.Context, string) (bool, error) { return false, nil }
func (c *stubCache) SetNX(context.Context, string, []byte, time.Duration) (bool, error) {
	return false, nil
}

func TestGetPrimaryDevice_Found(t *testing.T) {
	cache := &stubCache{
		getFn: func(_ context.Context, key string) ([]byte, bool, error) {
			assert.Equal(t, keys.AdminOnlineDevice("u1"), key)
			return []byte("device-1"), true, nil
		},
	}
	svc := adminonlinedevice.NewService(cache)

	deviceID, found, err := svc.GetPrimaryDevice(context.Background(), "u1")
	require.NoError(t, err)
	assert.True(t, found)
	assert.Equal(t, "device-1", deviceID)
}

func TestOfflineUserIDs_PipelinesAndReturnsOffline(t *testing.T) {
	var gotKeys []string
	cache := &stubCache{
		getManyFn: func(_ context.Context, ks []string) (map[string][]byte, error) {
			gotKeys = append([]string(nil), ks...)
			return map[string][]byte{
				keys.AdminOnlineDevice("u1"): []byte("d1"),
				keys.AdminOnlineDevice("u3"): []byte("d3"),
			}, nil
		},
	}
	svc := adminonlinedevice.NewService(cache)

	got, err := svc.OfflineUserIDs(context.Background(), []string{"u1", "", "u2", "u1", "u3"})
	require.NoError(t, err)
	assert.Equal(t, []string{"u2"}, got)
	assert.ElementsMatch(t, []string{
		keys.AdminOnlineDevice("u1"),
		keys.AdminOnlineDevice("u2"),
		keys.AdminOnlineDevice("u3"),
	}, gotKeys)
}

func TestOfflineUserIDs_Empty_NoIO(t *testing.T) {
	calls := 0
	cache := &stubCache{
		getManyFn: func(context.Context, []string) (map[string][]byte, error) {
			calls++
			return nil, nil
		},
	}
	svc := adminonlinedevice.NewService(cache)

	got, err := svc.OfflineUserIDs(context.Background(), nil)
	require.NoError(t, err)
	assert.Empty(t, got)
	assert.Equal(t, 0, calls)
}

func TestOfflineUserIDs_Error(t *testing.T) {
	wantErr := errors.New("redis down")
	cache := &stubCache{
		getManyFn: func(context.Context, []string) (map[string][]byte, error) {
			return nil, wantErr
		},
	}
	svc := adminonlinedevice.NewService(cache)

	_, err := svc.OfflineUserIDs(context.Background(), []string{"u1"})
	assert.ErrorIs(t, err, wantErr)
}
