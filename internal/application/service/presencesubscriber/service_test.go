package presencesubscriber_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"socket-gateway-service/internal/application/cache/keys"
	"socket-gateway-service/internal/application/port"
	"socket-gateway-service/internal/application/service/presencesubscriber"
	"socket-gateway-service/internal/domain/chat"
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
func (noopCache) EvalBatch(context.Context, string, []port.EvalCall) ([]port.EvalResult, error) {
	return nil, nil
}
func (noopCache) Exists(context.Context, string) (bool, error) { return false, nil }
func (noopCache) SetNX(context.Context, string, []byte, time.Duration) (bool, error) {
	return false, nil
}

type stubCache struct {
	noopCache
	hsetFn           func(ctx context.Context, key, field, value string, ttl time.Duration) error
	hdelFn           func(ctx context.Context, key string, fields ...string) error
	hgetAllFn        func(ctx context.Context, key string) (map[string]string, error)
	saddFn           func(ctx context.Context, items []port.SAddItem, ttl time.Duration) error
	sremFn           func(ctx context.Context, key string, members ...string) error
	smembersBatchFn  func(ctx context.Context, keys []string) ([][]string, error)
}

func (c *stubCache) HSetWithExpire(ctx context.Context, key, field, value string, ttl time.Duration) error {
	if c.hsetFn != nil {
		return c.hsetFn(ctx, key, field, value, ttl)
	}
	return nil
}
func (c *stubCache) HDel(ctx context.Context, key string, fields ...string) error {
	if c.hdelFn != nil {
		return c.hdelFn(ctx, key, fields...)
	}
	return nil
}
func (c *stubCache) HGetAll(ctx context.Context, key string) (map[string]string, error) {
	if c.hgetAllFn != nil {
		return c.hgetAllFn(ctx, key)
	}
	return map[string]string{}, nil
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
func (c *stubCache) SMembersBatch(ctx context.Context, keys []string) ([][]string, error) {
	if c.smembersBatchFn != nil {
		return c.smembersBatchFn(ctx, keys)
	}
	return nil, nil
}

func TestSubscribe_ValidationErrors(t *testing.T) {
	svc := presencesubscriber.NewServiceWithTTL(&stubCache{}, 0)
	assert.ErrorIs(t, svc.Subscribe(context.Background(), "", "d", "u"), chat.ErrEmptyReceiverID)
	assert.Error(t, svc.Subscribe(context.Background(), "w", "", "u"))
	assert.Error(t, svc.Subscribe(context.Background(), "w", "d", ""))
}

func TestSubscribe_WritesHashWithTTL(t *testing.T) {
	cache := &stubCache{hsetFn: func(_ context.Context, key, field, value string, ttl time.Duration) error {
		assert.Equal(t, keys.PresenceSubscribers("watched"), key)
		assert.Equal(t, "dev", field)
		assert.Equal(t, "sub-user", value)
		assert.Equal(t, time.Hour, ttl)
		return nil
	}}
	svc := presencesubscriber.NewServiceWithTTL(cache, 0)
	require.NoError(t, svc.Subscribe(context.Background(), "watched", "dev", "sub-user"))
}

func TestSubscribeGroup_ValidationErrors(t *testing.T) {
	svc := presencesubscriber.NewServiceWithTTL(&stubCache{}, 0)
	assert.Error(t, svc.SubscribeGroup(context.Background(), "", "u"))
	assert.Error(t, svc.SubscribeGroup(context.Background(), "g", ""))
}

func TestSubscribeGroup_WritesSetWithTTL(t *testing.T) {
	cache := &stubCache{saddFn: func(_ context.Context, items []port.SAddItem, ttl time.Duration) error {
		require.Len(t, items, 1)
		assert.Equal(t, keys.PresenceGroupSubscribers("g1"), items[0].Key)
		assert.Equal(t, []string{"u1"}, items[0].Members)
		assert.Equal(t, time.Hour, ttl)
		return nil
	}}
	svc := presencesubscriber.NewServiceWithTTL(cache, 0)
	require.NoError(t, svc.SubscribeGroup(context.Background(), "g1", "u1"))
}

func TestUnsubscribe_ValidationAndCall(t *testing.T) {
	svc := presencesubscriber.NewServiceWithTTL(&stubCache{}, 0)
	assert.ErrorIs(t, svc.Unsubscribe(context.Background(), "", "d"), chat.ErrEmptyReceiverID)
	assert.Error(t, svc.Unsubscribe(context.Background(), "w", ""))

	cache := &stubCache{hdelFn: func(_ context.Context, key string, fields ...string) error {
		assert.Equal(t, keys.PresenceSubscribers("w"), key)
		assert.Equal(t, []string{"d"}, fields)
		return nil
	}}
	require.NoError(t, presencesubscriber.NewServiceWithTTL(cache, 0).Unsubscribe(context.Background(), "w", "d"))
}

func TestUnsubscribeGroup_ValidationErrors(t *testing.T) {
	svc := presencesubscriber.NewServiceWithTTL(&stubCache{}, 0)
	assert.Error(t, svc.UnsubscribeGroup(context.Background(), "", "u"))
	assert.Error(t, svc.UnsubscribeGroup(context.Background(), "g", ""))
}

func TestUnsubscribeGroup_RemovesMember(t *testing.T) {
	cache := &stubCache{sremFn: func(_ context.Context, key string, members ...string) error {
		assert.Equal(t, keys.PresenceGroupSubscribers("g1"), key)
		assert.Equal(t, []string{"u1"}, members)
		return nil
	}}
	svc := presencesubscriber.NewServiceWithTTL(cache, 0)
	require.NoError(t, svc.UnsubscribeGroup(context.Background(), "g1", "u1"))
}

func TestUnsubscribeGroup_CacheError_Propagates(t *testing.T) {
	boom := errors.New("redis")
	cache := &stubCache{sremFn: func(context.Context, string, ...string) error {
		return boom
	}}
	err := presencesubscriber.NewServiceWithTTL(cache, 0).UnsubscribeGroup(context.Background(), "g1", "u1")
	assert.ErrorIs(t, err, boom)
}

func TestGroupSubscribers_EmptyInput_EmptyMap(t *testing.T) {
	svc := presencesubscriber.NewServiceWithTTL(&stubCache{}, 0)
	got, err := svc.GroupSubscribers(context.Background(), nil)
	require.NoError(t, err)
	assert.NotNil(t, got)
	assert.Empty(t, got)

	got, err = svc.GroupSubscribers(context.Background(), []string{"", ""})
	require.NoError(t, err)
	assert.Empty(t, got)
}

func TestGroupSubscribers_PipelinedBatch(t *testing.T) {
	cache := &stubCache{smembersBatchFn: func(_ context.Context, ks []string) ([][]string, error) {
		assert.Equal(t, []string{
			keys.PresenceGroupSubscribers("g1"),
			keys.PresenceGroupSubscribers("g2"),
		}, ks)
		return [][]string{
			{"u1", "u2"},
			nil, // missing key → treat as empty
		}, nil
	}}
	svc := presencesubscriber.NewServiceWithTTL(cache, 0)
	got, err := svc.GroupSubscribers(context.Background(), []string{"g1", "", "g2"})
	require.NoError(t, err)
	assert.Equal(t, []string{"u1", "u2"}, got["g1"])
	assert.Empty(t, got["g2"])
	assert.NotNil(t, got["g2"])
}

func TestGroupSubscribers_CacheError_Propagates(t *testing.T) {
	boom := errors.New("redis")
	cache := &stubCache{smembersBatchFn: func(context.Context, []string) ([][]string, error) {
		return nil, boom
	}}
	_, err := presencesubscriber.NewServiceWithTTL(cache, 0).GroupSubscribers(context.Background(), []string{"g1"})
	assert.ErrorIs(t, err, boom)
}

func TestSubscribers_EmptyWatched_ReturnsErr(t *testing.T) {
	svc := presencesubscriber.NewServiceWithTTL(&stubCache{}, 0)
	_, err := svc.Subscribers(context.Background(), "")
	assert.ErrorIs(t, err, chat.ErrEmptyReceiverID)
}

func TestSubscribers_SkipsCorruptEntries(t *testing.T) {
	cache := &stubCache{hgetAllFn: func(context.Context, string) (map[string]string, error) {
		return map[string]string{
			"dev1": "user1",
			"":     "user2",
			"dev3": "",
			"dev4": "user4",
		}, nil
	}}
	svc := presencesubscriber.NewServiceWithTTL(cache, 0)
	got, err := svc.Subscribers(context.Background(), "watched")
	require.NoError(t, err)
	assert.Len(t, got, 2)
	ids := map[string]string{}
	for _, s := range got {
		ids[s.DeviceID] = s.UserID
	}
	assert.Equal(t, "user1", ids["dev1"])
	assert.Equal(t, "user4", ids["dev4"])
}

func TestSubscribers_CacheError_Propagates(t *testing.T) {
	boom := errors.New("redis")
	cache := &stubCache{hgetAllFn: func(context.Context, string) (map[string]string, error) {
		return nil, boom
	}}
	_, err := presencesubscriber.NewServiceWithTTL(cache, 0).Subscribers(context.Background(), "w")
	assert.ErrorIs(t, err, boom)
}
