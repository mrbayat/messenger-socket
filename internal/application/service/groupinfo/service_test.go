package groupinfo_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"socket-gateway-service/internal/application/cache/keys"
	"socket-gateway-service/internal/application/port"
	"socket-gateway-service/internal/application/service/groupinfo"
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
	getFn func(ctx context.Context, key string) ([]byte, bool, error)
}

func (c *stubCache) Get(ctx context.Context, key string) ([]byte, bool, error) {
	if c.getFn != nil {
		return c.getFn(ctx, key)
	}
	return c.noopCache.Get(ctx, key)
}

type stubGroupClient struct {
	membersFn    func(ctx context.Context, groupID string) ([]string, error)
	membersCalls int
	activeFn     func(ctx context.Context, userID string) ([]string, error)
	activeCalls  int
}

func (c *stubGroupClient) GetGroupMembers(ctx context.Context, groupID string) ([]string, error) {
	c.membersCalls++
	if c.membersFn != nil {
		return c.membersFn(ctx, groupID)
	}
	return []string{}, nil
}

func (c *stubGroupClient) ListUserActiveGroups(ctx context.Context, userID string) ([]string, error) {
	c.activeCalls++
	if c.activeFn != nil {
		return c.activeFn(ctx, userID)
	}
	return []string{}, nil
}

func TestGetGroupMemberIDs_EmptyGroupID_ReturnsErrEmptyGroupID(t *testing.T) {
	svc := groupinfo.NewService(&stubCache{}, &stubGroupClient{})
	_, err := svc.GetGroupMemberIDs(context.Background(), "", "")
	assert.ErrorIs(t, err, groupinfo.ErrEmptyGroupID)
}

func TestGetGroupMemberIDs_CacheHit_FiltersActiveOnlyAndSkipsGRPC(t *testing.T) {
	client := &stubGroupClient{}
	cache := &stubCache{
		getFn: func(_ context.Context, key string) ([]byte, bool, error) {
			assert.Equal(t, keys.GroupMembers("g1"), key)
			return []byte(`[
				{"user_id":"u1","role":1,"status":1},
				{"user_id":"u2","role":3,"status":2},
				{"user_id":"u3","role":2,"status":1},
				{"user_id":"u4","role":3,"status":3}
			]`), true, nil
		},
	}
	svc := groupinfo.NewService(cache, client)

	got, err := svc.GetGroupMemberIDs(context.Background(), "g1", "")
	require.NoError(t, err)
	assert.Equal(t, []string{"u1", "u3"}, got)
	assert.Equal(t, 0, client.membersCalls)
}

func TestGetGroupMemberIDs_CacheHitEmptyArray_SkipsGRPC(t *testing.T) {
	client := &stubGroupClient{}
	cache := &stubCache{
		getFn: func(context.Context, string) ([]byte, bool, error) {
			return []byte(`[]`), true, nil
		},
	}
	svc := groupinfo.NewService(cache, client)

	got, err := svc.GetGroupMemberIDs(context.Background(), "g1", "")
	require.NoError(t, err)
	assert.Empty(t, got)
	assert.Equal(t, 0, client.membersCalls)
}

func TestGetGroupMemberIDs_CacheMiss_FallsThroughToGRPC(t *testing.T) {
	client := &stubGroupClient{
		membersFn: func(_ context.Context, groupID string) ([]string, error) {
			assert.Equal(t, "g1", groupID)
			return []string{"u1", "u2"}, nil
		},
	}
	svc := groupinfo.NewService(&stubCache{}, client)

	got, err := svc.GetGroupMemberIDs(context.Background(), "g1", "")
	require.NoError(t, err)
	assert.Equal(t, []string{"u1", "u2"}, got)
	assert.Equal(t, 1, client.membersCalls)
}

func TestGetGroupMemberIDs_CacheError_FallsThroughToGRPC(t *testing.T) {
	client := &stubGroupClient{
		membersFn: func(context.Context, string) ([]string, error) {
			return []string{"u1"}, nil
		},
	}
	cache := &stubCache{
		getFn: func(context.Context, string) ([]byte, bool, error) {
			return nil, false, errors.New("redis down")
		},
	}
	svc := groupinfo.NewService(cache, client)

	got, err := svc.GetGroupMemberIDs(context.Background(), "g1", "")
	require.NoError(t, err)
	assert.Equal(t, []string{"u1"}, got)
	assert.Equal(t, 1, client.membersCalls)
}

func TestGetGroupMemberIDs_BadJSON_FallsThroughToGRPC(t *testing.T) {
	client := &stubGroupClient{
		membersFn: func(context.Context, string) ([]string, error) {
			return []string{"u1"}, nil
		},
	}
	cache := &stubCache{
		getFn: func(context.Context, string) ([]byte, bool, error) {
			return []byte("not-json"), true, nil
		},
	}
	svc := groupinfo.NewService(cache, client)

	got, err := svc.GetGroupMemberIDs(context.Background(), "g1", "")
	require.NoError(t, err)
	assert.Equal(t, []string{"u1"}, got)
	assert.Equal(t, 1, client.membersCalls)
}

func TestGetGroupMemberIDs_GRPCError_Propagates(t *testing.T) {
	wantErr := errors.New("upstream down")
	client := &stubGroupClient{
		membersFn: func(context.Context, string) ([]string, error) {
			return nil, wantErr
		},
	}
	svc := groupinfo.NewService(&stubCache{}, client)

	_, err := svc.GetGroupMemberIDs(context.Background(), "g1", "")
	assert.ErrorIs(t, err, wantErr)
}

func TestGetGroupMemberIDs_ExcludeUserID(t *testing.T) {
	cache := &stubCache{
		getFn: func(context.Context, string) ([]byte, bool, error) {
			return []byte(`[
				{"user_id":"u1","role":1,"status":1},
				{"user_id":"u2","role":3,"status":1},
				{"user_id":"u3","role":3,"status":1}
			]`), true, nil
		},
	}
	svc := groupinfo.NewService(cache, &stubGroupClient{})

	got, err := svc.GetGroupMemberIDs(context.Background(), "g1", "u2")
	require.NoError(t, err)
	assert.Equal(t, []string{"u1", "u3"}, got)
}

func TestListUserActiveGroups_EmptyUserID_ReturnsErrEmptyUserID(t *testing.T) {
	svc := groupinfo.NewService(&stubCache{}, &stubGroupClient{})
	_, err := svc.ListUserActiveGroups(context.Background(), "")
	assert.ErrorIs(t, err, groupinfo.ErrEmptyUserID)
}

func TestListUserActiveGroups_CacheHit_SkipsGRPC(t *testing.T) {
	client := &stubGroupClient{}
	cache := &stubCache{
		getFn: func(_ context.Context, key string) ([]byte, bool, error) {
			assert.Equal(t, keys.UserActiveGroups("u1"), key)
			return []byte(`["g1","g2"]`), true, nil
		},
	}
	svc := groupinfo.NewService(cache, client)

	got, err := svc.ListUserActiveGroups(context.Background(), "u1")
	require.NoError(t, err)
	assert.Equal(t, []string{"g1", "g2"}, got)
	assert.Equal(t, 0, client.activeCalls)
}

func TestListUserActiveGroups_CacheHitEmptyArray_SkipsGRPC(t *testing.T) {
	client := &stubGroupClient{}
	cache := &stubCache{
		getFn: func(context.Context, string) ([]byte, bool, error) {
			return []byte(`[]`), true, nil
		},
	}
	svc := groupinfo.NewService(cache, client)

	got, err := svc.ListUserActiveGroups(context.Background(), "u1")
	require.NoError(t, err)
	assert.Empty(t, got)
	assert.NotNil(t, got)
	assert.Equal(t, 0, client.activeCalls)
}

func TestListUserActiveGroups_CacheMiss_FallsThroughToGRPC(t *testing.T) {
	client := &stubGroupClient{
		activeFn: func(_ context.Context, userID string) ([]string, error) {
			assert.Equal(t, "u1", userID)
			return []string{"g9", "g8"}, nil
		},
	}
	svc := groupinfo.NewService(&stubCache{}, client)

	got, err := svc.ListUserActiveGroups(context.Background(), "u1")
	require.NoError(t, err)
	assert.Equal(t, []string{"g9", "g8"}, got)
	assert.Equal(t, 1, client.activeCalls)
}

func TestListUserActiveGroups_CacheError_FallsThroughToGRPC(t *testing.T) {
	client := &stubGroupClient{
		activeFn: func(context.Context, string) ([]string, error) {
			return []string{"g1"}, nil
		},
	}
	cache := &stubCache{
		getFn: func(context.Context, string) ([]byte, bool, error) {
			return nil, false, errors.New("redis down")
		},
	}
	svc := groupinfo.NewService(cache, client)

	got, err := svc.ListUserActiveGroups(context.Background(), "u1")
	require.NoError(t, err)
	assert.Equal(t, []string{"g1"}, got)
	assert.Equal(t, 1, client.activeCalls)
}

func TestListUserActiveGroups_BadJSON_FallsThroughToGRPC(t *testing.T) {
	client := &stubGroupClient{
		activeFn: func(context.Context, string) ([]string, error) {
			return []string{"g1"}, nil
		},
	}
	cache := &stubCache{
		getFn: func(context.Context, string) ([]byte, bool, error) {
			return []byte("not-json"), true, nil
		},
	}
	svc := groupinfo.NewService(cache, client)

	got, err := svc.ListUserActiveGroups(context.Background(), "u1")
	require.NoError(t, err)
	assert.Equal(t, []string{"g1"}, got)
	assert.Equal(t, 1, client.activeCalls)
}

func TestListUserActiveGroups_GRPCError_Propagates(t *testing.T) {
	wantErr := errors.New("upstream down")
	client := &stubGroupClient{
		activeFn: func(context.Context, string) ([]string, error) {
			return nil, wantErr
		},
	}
	svc := groupinfo.NewService(&stubCache{}, client)

	_, err := svc.ListUserActiveGroups(context.Background(), "u1")
	assert.ErrorIs(t, err, wantErr)
}
