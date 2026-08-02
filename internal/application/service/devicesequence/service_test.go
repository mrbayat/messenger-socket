package devicesequence_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"socket-gateway-service/internal/application/port"
	"socket-gateway-service/internal/application/service/devicesequence"
	"socket-gateway-service/internal/domain/deviceevent"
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
	incrFn            func(ctx context.Context, key string) (int64, error)
	incrBatchValuesFn func(ctx context.Context, keys []string) ([]int64, error)
	getFn             func(ctx context.Context, key string) ([]byte, bool, error)
}

func (c *stubCache) Incr(ctx context.Context, key string) (int64, error) {
	if c.incrFn != nil {
		return c.incrFn(ctx, key)
	}
	return 0, nil
}
func (c *stubCache) IncrBatchValues(ctx context.Context, keys []string) ([]int64, error) {
	if c.incrBatchValuesFn != nil {
		return c.incrBatchValuesFn(ctx, keys)
	}
	return nil, nil
}
func (c *stubCache) Get(ctx context.Context, key string) ([]byte, bool, error) {
	if c.getFn != nil {
		return c.getFn(ctx, key)
	}
	return nil, false, nil
}

func TestGetNextSeq_EmptyDeviceID_ReturnsError(t *testing.T) {
	svc := devicesequence.NewService(&stubCache{})
	_, err := svc.GetNextSeq(context.Background(), "")
	require.Error(t, err)
	assert.Contains(t, err.Error(), "deviceID is required")
}

func TestGetNextSeq_Success_UsesDeviceSeqKey(t *testing.T) {
	cache := &stubCache{incrFn: func(_ context.Context, key string) (int64, error) {
		assert.Equal(t, deviceevent.DeviceSeqKey("dev-1"), key)
		return 7, nil
	}}
	svc := devicesequence.NewService(cache)
	seq, err := svc.GetNextSeq(context.Background(), "dev-1")
	require.NoError(t, err)
	assert.Equal(t, int64(7), seq)
}

func TestGetNextSeq_CacheError_Wrapped(t *testing.T) {
	boom := errors.New("redis")
	cache := &stubCache{incrFn: func(context.Context, string) (int64, error) { return 0, boom }}
	svc := devicesequence.NewService(cache)
	_, err := svc.GetNextSeq(context.Background(), "dev-1")
	require.Error(t, err)
	assert.ErrorIs(t, err, boom)
	assert.Contains(t, err.Error(), "incr")
}

func TestGetNextSeqBatch_Empty_NoIO(t *testing.T) {
	cache := &stubCache{incrBatchValuesFn: func(context.Context, []string) ([]int64, error) {
		t.Fatal("should not call")
		return nil, nil
	}}
	svc := devicesequence.NewService(cache)
	got, err := svc.GetNextSeqBatch(context.Background(), nil)
	require.NoError(t, err)
	assert.Empty(t, got)
}

func TestGetNextSeqBatch_EmptyDeviceInList_ReturnsError(t *testing.T) {
	svc := devicesequence.NewService(&stubCache{})
	_, err := svc.GetNextSeqBatch(context.Background(), []string{"a", ""})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "empty value")
}

func TestGetNextSeqBatch_Success_MapsByDeviceID(t *testing.T) {
	cache := &stubCache{incrBatchValuesFn: func(_ context.Context, keys []string) ([]int64, error) {
		assert.Equal(t, []string{
			deviceevent.DeviceSeqKey("d1"),
			deviceevent.DeviceSeqKey("d2"),
		}, keys)
		return []int64{1, 2}, nil
	}}
	svc := devicesequence.NewService(cache)
	got, err := svc.GetNextSeqBatch(context.Background(), []string{"d1", "d2"})
	require.NoError(t, err)
	assert.Equal(t, map[string]int64{"d1": 1, "d2": 2}, got)
}

func TestGetNextSeqBatch_LengthMismatch_ReturnsError(t *testing.T) {
	cache := &stubCache{incrBatchValuesFn: func(context.Context, []string) ([]int64, error) {
		return []int64{1}, nil
	}}
	svc := devicesequence.NewService(cache)
	_, err := svc.GetNextSeqBatch(context.Background(), []string{"d1", "d2"})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "length mismatch")
}

func TestGetCurrentSeq_EmptyDeviceID_ReturnsError(t *testing.T) {
	svc := devicesequence.NewService(&stubCache{})
	_, err := svc.GetCurrentSeq(context.Background(), "")
	require.Error(t, err)
}

func TestGetCurrentSeq_Miss_ReturnsZero(t *testing.T) {
	svc := devicesequence.NewService(&stubCache{})
	seq, err := svc.GetCurrentSeq(context.Background(), "dev")
	require.NoError(t, err)
	assert.Equal(t, int64(0), seq)
}

func TestGetCurrentSeq_ParsesValue(t *testing.T) {
	cache := &stubCache{getFn: func(context.Context, string) ([]byte, bool, error) {
		return []byte("42"), true, nil
	}}
	svc := devicesequence.NewService(cache)
	seq, err := svc.GetCurrentSeq(context.Background(), "dev")
	require.NoError(t, err)
	assert.Equal(t, int64(42), seq)
}

func TestGetCurrentSeq_BadValue_ReturnsError(t *testing.T) {
	cache := &stubCache{getFn: func(context.Context, string) ([]byte, bool, error) {
		return []byte("abc"), true, nil
	}}
	svc := devicesequence.NewService(cache)
	_, err := svc.GetCurrentSeq(context.Background(), "dev")
	require.Error(t, err)
	assert.Contains(t, err.Error(), "parse")
}
