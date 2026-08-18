package messagestatecursor_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"socket-gateway-service/internal/application/cache/keys"
	"socket-gateway-service/internal/application/port"
	"socket-gateway-service/internal/application/service/messagestatecursor"
)

type stubCache struct {
	hgetAllFn func(ctx context.Context, key string) (map[string]string, error)
}

func (c *stubCache) HealthCheck(context.Context) error                           { return nil }
func (c *stubCache) Close() error                                                { return nil }
func (c *stubCache) Get(context.Context, string) ([]byte, bool, error)           { return nil, false, nil }
func (c *stubCache) Set(context.Context, string, []byte, time.Duration) error    { return nil }
func (c *stubCache) Delete(context.Context, string) error                        { return nil }
func (c *stubCache) Expire(context.Context, string, time.Duration) (bool, error) { return false, nil }
func (c *stubCache) IncrBatch(context.Context, []string) error                   { return nil }
func (c *stubCache) Incr(context.Context, string) (int64, error)                 { return 0, nil }
func (c *stubCache) IncrBatchValues(context.Context, []string) ([]int64, error)  { return nil, nil }
func (c *stubCache) SetCardinality(context.Context, string) (int64, error)       { return 0, nil }
func (c *stubCache) SetCardinalityMany(context.Context, []string) (map[string]int64, error) {
	return map[string]int64{}, nil
}
func (c *stubCache) GetMany(context.Context, []string) (map[string][]byte, error) {
	return map[string][]byte{}, nil
}
func (c *stubCache) SMembers(context.Context, string) ([]string, error)          { return nil, nil }
func (c *stubCache) SMembersBatch(context.Context, []string) ([][]string, error) { return nil, nil }
func (c *stubCache) MGet(context.Context, []string) ([][]byte, error)            { return nil, nil }
func (c *stubCache) HGetAll(ctx context.Context, key string) (map[string]string, error) {
	if c.hgetAllFn != nil {
		return c.hgetAllFn(ctx, key)
	}
	return map[string]string{}, nil
}
func (c *stubCache) HSetWithExpire(context.Context, string, string, string, time.Duration) error {
	return nil
}
func (c *stubCache) HDel(context.Context, string, ...string) error                { return nil }
func (c *stubCache) HExists(context.Context, string, string) (bool, error)        { return false, nil }
func (c *stubCache) SIsMember(context.Context, string, string) (bool, error)      { return false, nil }
func (c *stubCache) SAddWithExpireBatch(context.Context, []port.SAddItem, time.Duration) error {
	return nil
}
func (c *stubCache) SAdd(context.Context, string, ...string) error              { return nil }
func (c *stubCache) SRem(context.Context, string, ...string) error              { return nil }
func (c *stubCache) ExpireBatch(context.Context, []string, time.Duration) error { return nil }
func (c *stubCache) Eval(context.Context, string, []string, []any) (int64, error) {
	return 0, nil
}
func (c *stubCache) EvalInt64s(context.Context, string, []string, []any) ([]int64, error) {
	return nil, nil
}
func (c *stubCache) Exists(context.Context, string) (bool, error) { return false, nil }
func (c *stubCache) SetNX(context.Context, string, []byte, time.Duration) (bool, error) {
	return false, nil
}

func TestIsAdvanced_NoStoredCursor_ReturnsTrue(t *testing.T) {
	cache := &stubCache{
		hgetAllFn: func(_ context.Context, key string) (map[string]string, error) {
			assert.Equal(t, keys.MessageState("u1"), key)
			return map[string]string{}, nil
		},
	}
	svc := messagestatecursor.NewService(cache)

	got, err := svc.IsAdvanced(context.Background(), "u1", "chat-1", messagestatecursor.KindDelivered, "018f1234-5678-7890-abcd-ef1234567891")
	require.NoError(t, err)
	assert.True(t, got)
}

func TestIsAdvanced_NewCursorGreater_ReturnsTrue(t *testing.T) {
	cache := &stubCache{
		hgetAllFn: func(context.Context, string) (map[string]string, error) {
			return map[string]string{
				keys.MessageStateDeliveredField("chat-1"): "018f1234-5678-7890-abcd-ef1234567890",
			}, nil
		},
	}
	svc := messagestatecursor.NewService(cache)

	got, err := svc.IsAdvanced(context.Background(), "u1", "chat-1", messagestatecursor.KindDelivered, "018f1234-5678-7890-abcd-ef1234567891")
	require.NoError(t, err)
	assert.True(t, got)
}

func TestIsAdvanced_NewCursorNotGreater_ReturnsFalse(t *testing.T) {
	cache := &stubCache{
		hgetAllFn: func(context.Context, string) (map[string]string, error) {
			return map[string]string{
				keys.MessageStateSeenField("chat-1"): "018f1234-5678-7890-abcd-ef1234567899",
			}, nil
		},
	}
	svc := messagestatecursor.NewService(cache)

	got, err := svc.IsAdvanced(context.Background(), "u1", "chat-1", messagestatecursor.KindSeen, "018f1234-5678-7890-abcd-ef1234567891")
	require.NoError(t, err)
	assert.False(t, got)
}

func TestIsAdvanced_RedisError_Propagates(t *testing.T) {
	redisErr := errors.New("redis down")
	cache := &stubCache{
		hgetAllFn: func(context.Context, string) (map[string]string, error) {
			return nil, redisErr
		},
	}
	svc := messagestatecursor.NewService(cache)

	got, err := svc.IsAdvanced(context.Background(), "u1", "chat-1", messagestatecursor.KindDelivered, "018f1234-5678-7890-abcd-ef1234567891")
	assert.ErrorIs(t, err, redisErr)
	assert.False(t, got)
}
