package userblock_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"socket-gateway-service/internal/application/cache/keys"
	"socket-gateway-service/internal/application/port"
	"socket-gateway-service/internal/application/service/userblock"
	"socket-gateway-service/internal/domain/block"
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
	smembersFn      func(ctx context.Context, key string) ([]string, error)
	smembersBatchFn func(ctx context.Context, keys []string) ([][]string, error)
	sisMemberFn     func(ctx context.Context, key, member string) (bool, error)
}

func (c *stubCache) SMembers(ctx context.Context, key string) ([]string, error) {
	if c.smembersFn != nil {
		return c.smembersFn(ctx, key)
	}
	return nil, nil
}

func (c *stubCache) SMembersBatch(ctx context.Context, keys []string) ([][]string, error) {
	if c.smembersBatchFn != nil {
		return c.smembersBatchFn(ctx, keys)
	}
	return make([][]string, len(keys)), nil
}

func (c *stubCache) SIsMember(ctx context.Context, key, member string) (bool, error) {
	if c.sisMemberFn != nil {
		return c.sisMemberFn(ctx, key, member)
	}
	return false, nil
}

func TestListBlockedUsers_EmptyUserID_ReturnsErr(t *testing.T) {
	svc := userblock.NewService(&stubCache{})
	_, err := svc.ListBlockedUsers(context.Background(), "")
	assert.ErrorIs(t, err, block.ErrEmptyUserID)
}

func TestListBlockedUsers_Miss_ReturnsEmptyNonNilMap(t *testing.T) {
	cache := &stubCache{smembersFn: func(_ context.Context, key string) ([]string, error) {
		assert.Equal(t, keys.UserBlockList("u1"), key)
		return nil, nil
	}}
	svc := userblock.NewService(cache)
	got, err := svc.ListBlockedUsers(context.Background(), "u1")
	require.NoError(t, err)
	require.NotNil(t, got)
	assert.Empty(t, got)
}

func TestListBlockedUsers_Members_ReturnedAsSet(t *testing.T) {
	cache := &stubCache{smembersFn: func(context.Context, string) ([]string, error) {
		return []string{"b1", "b2"}, nil
	}}
	svc := userblock.NewService(cache)
	got, err := svc.ListBlockedUsers(context.Background(), "u1")
	require.NoError(t, err)
	_, ok1 := got["b1"]
	_, ok2 := got["b2"]
	assert.True(t, ok1)
	assert.True(t, ok2)
}

func TestListBlockedUsers_CacheError_Propagates(t *testing.T) {
	boom := errors.New("redis")
	cache := &stubCache{smembersFn: func(context.Context, string) ([]string, error) {
		return nil, boom
	}}
	svc := userblock.NewService(cache)
	_, err := svc.ListBlockedUsers(context.Background(), "u1")
	assert.ErrorIs(t, err, boom)
}

func TestIsBlocked_EmptyIDs_ReturnSentinels(t *testing.T) {
	svc := userblock.NewService(&stubCache{})
	_, err := svc.IsBlocked(context.Background(), "", "b")
	assert.ErrorIs(t, err, block.ErrEmptyUserID)
	_, err = svc.IsBlocked(context.Background(), "a", "")
	assert.ErrorIs(t, err, block.ErrEmptyBlockedID)
}

func TestIsBlocked_TrueAndFalse(t *testing.T) {
	cache := &stubCache{sisMemberFn: func(_ context.Context, key, member string) (bool, error) {
		assert.Equal(t, keys.UserBlockList("a"), key)
		return member == "b", nil
	}}
	svc := userblock.NewService(cache)

	ok, err := svc.IsBlocked(context.Background(), "a", "b")
	require.NoError(t, err)
	assert.True(t, ok)

	ok, err = svc.IsBlocked(context.Background(), "a", "c")
	require.NoError(t, err)
	assert.False(t, ok)
}

func TestIsEitherBlocked_EmptyOrSelf(t *testing.T) {
	svc := userblock.NewService(&stubCache{})
	_, err := svc.IsEitherBlocked(context.Background(), "", "b")
	assert.ErrorIs(t, err, block.ErrEmptyUserID)
	_, err = svc.IsEitherBlocked(context.Background(), "a", "")
	assert.ErrorIs(t, err, block.ErrEmptyUserID)

	ok, err := svc.IsEitherBlocked(context.Background(), "same", "same")
	require.NoError(t, err)
	assert.False(t, ok)
}

func TestIsEitherBlocked_ABlocksB(t *testing.T) {
	cache := &stubCache{smembersBatchFn: func(_ context.Context, ks []string) ([][]string, error) {
		assert.Equal(t, []string{keys.UserBlockList("a"), keys.UserBlockList("b")}, ks)
		return [][]string{{"b"}, {}}, nil
	}}
	svc := userblock.NewService(cache)
	ok, err := svc.IsEitherBlocked(context.Background(), "a", "b")
	require.NoError(t, err)
	assert.True(t, ok)
}

func TestIsEitherBlocked_BBlocksA(t *testing.T) {
	cache := &stubCache{smembersBatchFn: func(context.Context, []string) ([][]string, error) {
		return [][]string{{}, {"a"}}, nil
	}}
	svc := userblock.NewService(cache)
	ok, err := svc.IsEitherBlocked(context.Background(), "a", "b")
	require.NoError(t, err)
	assert.True(t, ok)
}

func TestIsEitherBlocked_Neither_ReturnsFalse(t *testing.T) {
	cache := &stubCache{smembersBatchFn: func(context.Context, []string) ([][]string, error) {
		return [][]string{{"x"}, {"y"}}, nil
	}}
	svc := userblock.NewService(cache)
	ok, err := svc.IsEitherBlocked(context.Background(), "a", "b")
	require.NoError(t, err)
	assert.False(t, ok)
}

func TestIsEitherBlockedMany_EmptyViewer_ReturnsErr(t *testing.T) {
	svc := userblock.NewService(&stubCache{})
	_, err := svc.IsEitherBlockedMany(context.Background(), "", []string{"t"})
	assert.ErrorIs(t, err, block.ErrEmptyUserID)
}

func TestIsEitherBlockedMany_EmptyTargets_NoIO(t *testing.T) {
	cache := &stubCache{smembersBatchFn: func(context.Context, []string) ([][]string, error) {
		t.Fatal("should not call cache")
		return nil, nil
	}}
	svc := userblock.NewService(cache)
	got, err := svc.IsEitherBlockedMany(context.Background(), "viewer", nil)
	require.NoError(t, err)
	require.NotNil(t, got)
	assert.Empty(t, got)
}

func TestIsEitherBlockedMany_SelfAndDuplicatesAndBlocks(t *testing.T) {
	cache := &stubCache{smembersBatchFn: func(_ context.Context, ks []string) ([][]string, error) {
		// viewer + unique real targets t1, t2
		assert.Equal(t, keys.UserBlockList("viewer"), ks[0])
		assert.Len(t, ks, 3)
		return [][]string{
			{"t1"}, // viewer blocks t1
			{},     // t1's set
			{"viewer"}, // t2 blocks viewer
		}, nil
	}}
	svc := userblock.NewService(cache)

	got, err := svc.IsEitherBlockedMany(context.Background(), "viewer", []string{"viewer", "t1", "t2", "t1"})
	require.NoError(t, err)
	assert.False(t, got["viewer"])
	assert.True(t, got["t1"])
	assert.True(t, got["t2"])
}

func TestIsEitherBlockedMany_EmptyTargetID_ReturnsErr(t *testing.T) {
	svc := userblock.NewService(&stubCache{})
	_, err := svc.IsEitherBlockedMany(context.Background(), "viewer", []string{""})
	assert.ErrorIs(t, err, block.ErrEmptyUserID)
}

func TestIsBlockedByMany_EmptyViewer_ReturnsErr(t *testing.T) {
	svc := userblock.NewService(&stubCache{})
	_, err := svc.IsBlockedByMany(context.Background(), "", []string{"t"})
	assert.ErrorIs(t, err, block.ErrEmptyUserID)
}

func TestIsBlockedByMany_EmptyTargets_NoIO(t *testing.T) {
	cache := &stubCache{smembersBatchFn: func(context.Context, []string) ([][]string, error) {
		t.Fatal("should not call cache")
		return nil, nil
	}}
	svc := userblock.NewService(cache)
	got, err := svc.IsBlockedByMany(context.Background(), "viewer", nil)
	require.NoError(t, err)
	require.NotNil(t, got)
	assert.Empty(t, got)
}

func TestIsBlockedByMany_OnlyTargetDirection(t *testing.T) {
	cache := &stubCache{smembersBatchFn: func(_ context.Context, ks []string) ([][]string, error) {
		assert.Equal(t, []string{keys.UserBlockList("t1"), keys.UserBlockList("t2")}, ks,
			"viewer's own block set must not be read")
		return [][]string{
			{"someone-else"}, // t1 has not blocked viewer
			{"viewer"},       // t2 blocked viewer
		}, nil
	}}
	svc := userblock.NewService(cache)

	got, err := svc.IsBlockedByMany(context.Background(), "viewer", []string{"viewer", "t1", "t2", "t1"})
	require.NoError(t, err)
	assert.Equal(t, map[string]bool{"viewer": false, "t1": false, "t2": true}, got)
}

func TestIsBlockedByMany_CacheErrorPropagates(t *testing.T) {
	boom := errors.New("redis down")
	cache := &stubCache{smembersBatchFn: func(context.Context, []string) ([][]string, error) {
		return nil, boom
	}}
	svc := userblock.NewService(cache)
	_, err := svc.IsBlockedByMany(context.Background(), "viewer", []string{"t1"})
	assert.ErrorIs(t, err, boom)
}

func TestIsBlockedByMany_EmptyTargetID_ReturnsErr(t *testing.T) {
	svc := userblock.NewService(&stubCache{})
	_, err := svc.IsBlockedByMany(context.Background(), "viewer", []string{""})
	assert.ErrorIs(t, err, block.ErrEmptyUserID)
}
