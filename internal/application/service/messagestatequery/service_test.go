package messagestatequery_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"socket-gateway-service/internal/application/cache/keys"
	"socket-gateway-service/internal/application/port"
	"socket-gateway-service/internal/application/service/messagestatequery"
	domain "socket-gateway-service/internal/domain/messagestate"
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
func (noopCache) HDel(context.Context, string, ...string) error                { return nil }
func (noopCache) HExists(context.Context, string, string) (bool, error)        { return false, nil }
func (noopCache) SIsMember(context.Context, string, string) (bool, error)      { return false, nil }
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
	hgetAllFn func(ctx context.Context, key string) (map[string]string, error)
}

func (c *stubCache) HGetAll(ctx context.Context, key string) (map[string]string, error) {
	if c.hgetAllFn != nil {
		return c.hgetAllFn(ctx, key)
	}
	return c.noopCache.HGetAll(ctx, key)
}

type stubMessageStateClient struct {
	getFn func(ctx context.Context, userID string) ([]domain.ChatMessageState, error)
	calls int
}

func (c *stubMessageStateClient) GetMessageStates(ctx context.Context, userID string) ([]domain.ChatMessageState, error) {
	c.calls++
	if c.getFn != nil {
		return c.getFn(ctx, userID)
	}
	return nil, nil
}

func TestGetMessageStates_EmptyUserID_ReturnsErrEmptyUserID(t *testing.T) {
	svc := messagestatequery.NewService(&stubCache{}, &stubMessageStateClient{})

	got, err := svc.GetMessageStates(context.Background(), "")
	assert.ErrorIs(t, err, messagestatequery.ErrEmptyUserID)
	assert.Nil(t, got)
}

func TestGetMessageStates_CacheHit_ReturnsParsedStatesWithoutGRPC(t *testing.T) {
	cache := &stubCache{
		hgetAllFn: func(_ context.Context, key string) (map[string]string, error) {
			assert.Equal(t, keys.MessageState("u1"), key)
			return map[string]string{
				"seen:chat-1":      "s1",
				"delivered:chat-1": "d1",
			}, nil
		},
	}
	client := &stubMessageStateClient{}

	svc := messagestatequery.NewService(cache, client)
	got, err := svc.GetMessageStates(context.Background(), "u1")
	require.NoError(t, err)
	assert.Equal(t, []domain.ChatMessageState{
		{ChatID: "chat-1", LastSeenMsgID: "s1", LastDeliveredMsgID: "d1"},
	}, got)
	assert.Equal(t, 0, client.calls)
}

func TestGetMessageStates_CacheMiss_FallsBackToGRPC(t *testing.T) {
	want := []domain.ChatMessageState{
		{ChatID: "chat-2", LastSeenMsgID: "s2", LastDeliveredMsgID: "d2"},
	}
	client := &stubMessageStateClient{
		getFn: func(_ context.Context, userID string) ([]domain.ChatMessageState, error) {
			assert.Equal(t, "u2", userID)
			return want, nil
		},
	}

	svc := messagestatequery.NewService(&stubCache{}, client)
	got, err := svc.GetMessageStates(context.Background(), "u2")
	require.NoError(t, err)
	assert.Equal(t, want, got)
	assert.Equal(t, 1, client.calls)
}

func TestGetMessageStates_RedisError_Propagates(t *testing.T) {
	redisErr := errors.New("redis down")
	cache := &stubCache{
		hgetAllFn: func(context.Context, string) (map[string]string, error) {
			return nil, redisErr
		},
	}
	client := &stubMessageStateClient{}

	svc := messagestatequery.NewService(cache, client)
	got, err := svc.GetMessageStates(context.Background(), "u1")
	assert.ErrorIs(t, err, redisErr)
	assert.Nil(t, got)
	assert.Equal(t, 0, client.calls)
}

func TestGetMessageStates_GRPCError_Propagates(t *testing.T) {
	grpcErr := errors.New("grpc down")
	client := &stubMessageStateClient{
		getFn: func(context.Context, string) ([]domain.ChatMessageState, error) {
			return nil, grpcErr
		},
	}

	svc := messagestatequery.NewService(&stubCache{}, client)
	got, err := svc.GetMessageStates(context.Background(), "u1")
	assert.ErrorIs(t, err, grpcErr)
	assert.Nil(t, got)
	assert.Equal(t, 1, client.calls)
}
