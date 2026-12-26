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
	"socket-gateway-service/internal/domain/group"
)

type noopCache struct{}

func (noopCache) HealthCheck(context.Context) error                           { return nil }
func (noopCache) Close() error                                                { return nil }
func (noopCache) Get(context.Context, string) ([]byte, bool, error)           { return nil, false, nil }
func (noopCache) Set(context.Context, string, []byte, time.Duration) error    { return nil }
func (noopCache) Delete(context.Context, string) error                        { return nil }
func (noopCache) Expire(context.Context, string, time.Duration) (bool, error) { return false, nil }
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
	groupsFn     func(ctx context.Context, userID string) ([]group.UserGroup, error)
	groupsCalls  int
	versionFn    func(ctx context.Context, userID string) (string, error)
	versionCalls int
}

func (c *stubGroupClient) GetGroupMembers(ctx context.Context, groupID string) ([]string, error) {
	c.membersCalls++
	if c.membersFn != nil {
		return c.membersFn(ctx, groupID)
	}
	return []string{}, nil
}

func (c *stubGroupClient) ListUserGroups(ctx context.Context, userID string) ([]group.UserGroup, error) {
	c.groupsCalls++
	if c.groupsFn != nil {
		return c.groupsFn(ctx, userID)
	}
	return []group.UserGroup{}, nil
}

func (c *stubGroupClient) GetUserGroupsVersion(ctx context.Context, userID string) (string, error) {
	c.versionCalls++
	if c.versionFn != nil {
		return c.versionFn(ctx, userID)
	}
	return "-", nil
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

func TestListUserGroups_EmptyUserID_ReturnsErrEmptyUserID(t *testing.T) {
	svc := groupinfo.NewService(&stubCache{}, &stubGroupClient{})
	_, err := svc.ListUserGroups(context.Background(), "")
	assert.ErrorIs(t, err, groupinfo.ErrEmptyUserID)
}

func TestListUserGroups_CacheHit_SkipsGRPC(t *testing.T) {
	client := &stubGroupClient{}
	cache := &stubCache{
		getFn: func(_ context.Context, key string) ([]byte, bool, error) {
			assert.Equal(t, keys.UserGroups("u1"), key)
			return []byte(`[
				{"group_id":"g1","created_by":"u9","joined_at":"2026-01-02T03:04:05.123456789Z","is_active":true},
				{"group_id":"g2","created_by":"u8","joined_at":"2026-02-03T04:05:06Z","is_active":false}
			]`), true, nil
		},
	}
	svc := groupinfo.NewService(cache, client)

	got, err := svc.ListUserGroups(context.Background(), "u1")
	require.NoError(t, err)
	assert.Equal(t, []group.UserGroup{
		{GroupID: "g1", IsActive: true, CreatedBy: "u9", JoinedAt: "2026-01-02T03:04:05.123456789Z"},
		{GroupID: "g2", IsActive: false, CreatedBy: "u8", JoinedAt: "2026-02-03T04:05:06Z"},
	}, got)
	assert.Equal(t, 0, client.groupsCalls)
}

func TestListUserGroups_CacheMissingJoinedAt_FallsThroughToGRPC(t *testing.T) {
	client := &stubGroupClient{
		groupsFn: func(_ context.Context, userID string) ([]group.UserGroup, error) {
			assert.Equal(t, "u1", userID)
			return []group.UserGroup{{
				GroupID: "g1", IsActive: true, CreatedBy: "u9", JoinedAt: "2026-01-02T03:04:05Z",
			}}, nil
		},
	}
	cache := &stubCache{
		getFn: func(context.Context, string) ([]byte, bool, error) {
			return []byte(`[{"group_id":"g1","is_active":true}]`), true, nil
		},
	}
	svc := groupinfo.NewService(cache, client)

	got, err := svc.ListUserGroups(context.Background(), "u1")
	require.NoError(t, err)
	assert.Equal(t, []group.UserGroup{{
		GroupID: "g1", IsActive: true, CreatedBy: "u9", JoinedAt: "2026-01-02T03:04:05Z",
	}}, got)
	assert.Equal(t, 1, client.groupsCalls)
}

func TestListUserGroups_CacheHitEmptyArray_SkipsGRPC(t *testing.T) {
	client := &stubGroupClient{}
	cache := &stubCache{
		getFn: func(context.Context, string) ([]byte, bool, error) {
			return []byte(`[]`), true, nil
		},
	}
	svc := groupinfo.NewService(cache, client)

	got, err := svc.ListUserGroups(context.Background(), "u1")
	require.NoError(t, err)
	assert.Empty(t, got)
	assert.NotNil(t, got)
	assert.Equal(t, 0, client.groupsCalls)
}

func TestListUserGroups_LegacyStringArray_FallsThroughToGRPC(t *testing.T) {
	client := &stubGroupClient{
		groupsFn: func(_ context.Context, userID string) ([]group.UserGroup, error) {
			assert.Equal(t, "u1", userID)
			return []group.UserGroup{{GroupID: "g9", IsActive: true}}, nil
		},
	}
	cache := &stubCache{
		getFn: func(context.Context, string) ([]byte, bool, error) {
			return []byte(`["g1","g2"]`), true, nil
		},
	}
	svc := groupinfo.NewService(cache, client)

	got, err := svc.ListUserGroups(context.Background(), "u1")
	require.NoError(t, err)
	assert.Equal(t, []group.UserGroup{{GroupID: "g9", IsActive: true}}, got)
	assert.Equal(t, 1, client.groupsCalls)
}

func TestListUserGroups_CacheMiss_FallsThroughToGRPC(t *testing.T) {
	client := &stubGroupClient{
		groupsFn: func(_ context.Context, userID string) ([]group.UserGroup, error) {
			assert.Equal(t, "u1", userID)
			return []group.UserGroup{
				{GroupID: "g9", IsActive: true},
				{GroupID: "g8", IsActive: false},
			}, nil
		},
	}
	svc := groupinfo.NewService(&stubCache{}, client)

	got, err := svc.ListUserGroups(context.Background(), "u1")
	require.NoError(t, err)
	assert.Equal(t, []group.UserGroup{
		{GroupID: "g9", IsActive: true},
		{GroupID: "g8", IsActive: false},
	}, got)
	assert.Equal(t, 1, client.groupsCalls)
}

func TestListUserGroups_CacheError_FallsThroughToGRPC(t *testing.T) {
	client := &stubGroupClient{
		groupsFn: func(context.Context, string) ([]group.UserGroup, error) {
			return []group.UserGroup{{GroupID: "g1", IsActive: true}}, nil
		},
	}
	cache := &stubCache{
		getFn: func(context.Context, string) ([]byte, bool, error) {
			return nil, false, errors.New("redis down")
		},
	}
	svc := groupinfo.NewService(cache, client)

	got, err := svc.ListUserGroups(context.Background(), "u1")
	require.NoError(t, err)
	assert.Equal(t, []group.UserGroup{{GroupID: "g1", IsActive: true}}, got)
	assert.Equal(t, 1, client.groupsCalls)
}

func TestListUserGroups_BadJSON_FallsThroughToGRPC(t *testing.T) {
	client := &stubGroupClient{
		groupsFn: func(context.Context, string) ([]group.UserGroup, error) {
			return []group.UserGroup{{GroupID: "g1", IsActive: true}}, nil
		},
	}
	cache := &stubCache{
		getFn: func(context.Context, string) ([]byte, bool, error) {
			return []byte("not-json"), true, nil
		},
	}
	svc := groupinfo.NewService(cache, client)

	got, err := svc.ListUserGroups(context.Background(), "u1")
	require.NoError(t, err)
	assert.Equal(t, []group.UserGroup{{GroupID: "g1", IsActive: true}}, got)
	assert.Equal(t, 1, client.groupsCalls)
}

func TestListUserGroups_GRPCError_Propagates(t *testing.T) {
	wantErr := errors.New("upstream down")
	client := &stubGroupClient{
		groupsFn: func(context.Context, string) ([]group.UserGroup, error) {
			return nil, wantErr
		},
	}
	svc := groupinfo.NewService(&stubCache{}, client)

	_, err := svc.ListUserGroups(context.Background(), "u1")
	assert.ErrorIs(t, err, wantErr)
}

func TestListUserActiveGroups_FiltersInactive(t *testing.T) {
	client := &stubGroupClient{
		groupsFn: func(context.Context, string) ([]group.UserGroup, error) {
			return []group.UserGroup{
				{GroupID: "g1", IsActive: true},
				{GroupID: "g2", IsActive: false},
				{GroupID: "g3", IsActive: true},
			}, nil
		},
	}
	svc := groupinfo.NewService(&stubCache{}, client)

	got, err := svc.ListUserActiveGroups(context.Background(), "u1")
	require.NoError(t, err)
	assert.Equal(t, []string{"g1", "g3"}, got)
}

func TestListUserActiveGroups_EmptyUserID_ReturnsErrEmptyUserID(t *testing.T) {
	svc := groupinfo.NewService(&stubCache{}, &stubGroupClient{})
	_, err := svc.ListUserActiveGroups(context.Background(), "")
	assert.ErrorIs(t, err, groupinfo.ErrEmptyUserID)
}

func TestGetUserGroupsVersion_EmptyUserID_ReturnsErrEmptyUserID(t *testing.T) {
	svc := groupinfo.NewService(&stubCache{}, &stubGroupClient{})
	_, err := svc.GetUserGroupsVersion(context.Background(), "")
	assert.ErrorIs(t, err, groupinfo.ErrEmptyUserID)
}

func TestGetUserGroupsVersion_CacheHit_SkipsGRPC(t *testing.T) {
	client := &stubGroupClient{}
	cache := &stubCache{
		getFn: func(_ context.Context, key string) ([]byte, bool, error) {
			assert.Equal(t, keys.UserGroupsVersion("u1"), key)
			return []byte("a1b2c3d4-e5f6-7890-abcd-ef1234567890"), true, nil
		},
	}
	svc := groupinfo.NewService(cache, client)

	got, err := svc.GetUserGroupsVersion(context.Background(), "u1")
	require.NoError(t, err)
	assert.Equal(t, "a1b2c3d4-e5f6-7890-abcd-ef1234567890", got)
	assert.Equal(t, 0, client.versionCalls)
}

func TestGetUserGroupsVersion_CacheHitSentinel_SkipsGRPC(t *testing.T) {
	client := &stubGroupClient{}
	cache := &stubCache{
		getFn: func(context.Context, string) ([]byte, bool, error) {
			return []byte("-"), true, nil
		},
	}
	svc := groupinfo.NewService(cache, client)

	got, err := svc.GetUserGroupsVersion(context.Background(), "u1")
	require.NoError(t, err)
	assert.Equal(t, "-", got)
	assert.Equal(t, 0, client.versionCalls)
}

func TestGetUserGroupsVersion_CacheMiss_FallsThroughToGRPC(t *testing.T) {
	client := &stubGroupClient{
		versionFn: func(_ context.Context, userID string) (string, error) {
			assert.Equal(t, "u1", userID)
			return "a1b2c3d4-e5f6-7890-abcd-ef1234567890", nil
		},
	}
	svc := groupinfo.NewService(&stubCache{}, client)

	got, err := svc.GetUserGroupsVersion(context.Background(), "u1")
	require.NoError(t, err)
	assert.Equal(t, "a1b2c3d4-e5f6-7890-abcd-ef1234567890", got)
	assert.Equal(t, 1, client.versionCalls)
}

func TestGetUserGroupsVersion_CacheError_FallsThroughToGRPC(t *testing.T) {
	client := &stubGroupClient{
		versionFn: func(context.Context, string) (string, error) {
			return "-", nil
		},
	}
	cache := &stubCache{
		getFn: func(context.Context, string) ([]byte, bool, error) {
			return nil, false, errors.New("redis down")
		},
	}
	svc := groupinfo.NewService(cache, client)

	got, err := svc.GetUserGroupsVersion(context.Background(), "u1")
	require.NoError(t, err)
	assert.Equal(t, "-", got)
	assert.Equal(t, 1, client.versionCalls)
}

func TestGetUserGroupsVersion_GRPCError_Propagates(t *testing.T) {
	wantErr := errors.New("upstream down")
	client := &stubGroupClient{
		versionFn: func(context.Context, string) (string, error) {
			return "", wantErr
		},
	}
	svc := groupinfo.NewService(&stubCache{}, client)

	_, err := svc.GetUserGroupsVersion(context.Background(), "u1")
	assert.ErrorIs(t, err, wantErr)
}
