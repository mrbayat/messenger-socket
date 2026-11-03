package groupinfo_test

import (
	"context"
	"encoding/json"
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
	getFn       func(ctx context.Context, key string) ([]byte, bool, error)
	existsFn    func(ctx context.Context, key string) (bool, error)
	hGetAllFn   func(ctx context.Context, key string) (map[string]string, error)
	sMembersFn  func(ctx context.Context, key string) ([]string, error)
	sIsMemberFn func(ctx context.Context, key, member string) (bool, error)
}

func (c *stubCache) Get(ctx context.Context, key string) ([]byte, bool, error) {
	if c.getFn != nil {
		return c.getFn(ctx, key)
	}
	return c.noopCache.Get(ctx, key)
}

func (c *stubCache) Exists(ctx context.Context, key string) (bool, error) {
	if c.existsFn != nil {
		return c.existsFn(ctx, key)
	}
	return c.noopCache.Exists(ctx, key)
}

func (c *stubCache) HGetAll(ctx context.Context, key string) (map[string]string, error) {
	if c.hGetAllFn != nil {
		return c.hGetAllFn(ctx, key)
	}
	return c.noopCache.HGetAll(ctx, key)
}

func (c *stubCache) SMembers(ctx context.Context, key string) ([]string, error) {
	if c.sMembersFn != nil {
		return c.sMembersFn(ctx, key)
	}
	return c.noopCache.SMembers(ctx, key)
}

func (c *stubCache) SIsMember(ctx context.Context, key, member string) (bool, error) {
	if c.sIsMemberFn != nil {
		return c.sIsMemberFn(ctx, key, member)
	}
	return c.noopCache.SIsMember(ctx, key, member)
}

type stubGroupClient struct {
	configFn     func(ctx context.Context, groupID string) (group.Group, error)
	configCalls  int
	membersFn    func(ctx context.Context, groupID string) (group.MemberList, error)
	membersCalls int
	activeFn     func(ctx context.Context, userID string) ([]string, error)
	activeCalls  int
}

func (c *stubGroupClient) GetGroupConfig(ctx context.Context, groupID string) (group.Group, error) {
	c.configCalls++
	if c.configFn != nil {
		return c.configFn(ctx, groupID)
	}
	return group.Group{}, nil
}

func (c *stubGroupClient) GetGroupMembers(ctx context.Context, groupID string) (group.MemberList, error) {
	c.membersCalls++
	if c.membersFn != nil {
		return c.membersFn(ctx, groupID)
	}
	return group.MemberList{}, nil
}

func (c *stubGroupClient) ListUserActiveGroups(ctx context.Context, userID string) ([]string, error) {
	c.activeCalls++
	if c.activeFn != nil {
		return c.activeFn(ctx, userID)
	}
	return []string{}, nil
}

func sampleGroup() group.Group {
	desc := "hello"
	return group.Group{
		ID:           "g1",
		Name:         "team",
		Description:  &desc,
		OwnerID:      "u1",
		CreatedBy:    "u1",
		MembersCount: 2,
		AdminsCount:  1,
		MaxMembers:   256,
		Version:      3,
		CreatedAt:    "2026-09-06T12:34:56.789Z",
		UpdatedAt:    "2026-09-06T12:34:56.789Z",
		Settings: group.Settings{
			GroupID:           "g1",
			JoinPolicy:        group.JoinPolicyInviteOnly,
			SendNewMessages:   true,
			EditGroupSettings: false,
		},
	}
}

func TestGetGroupInfo_EmptyGroupID_ReturnsErrEmptyGroupID(t *testing.T) {
	svc := groupinfo.NewService(&stubCache{}, &stubGroupClient{})
	_, err := svc.GetGroupInfo(context.Background(), "")
	assert.ErrorIs(t, err, groupinfo.ErrEmptyGroupID)
}

func TestGetGroupInfo_CacheHit_SkipsGRPC(t *testing.T) {
	want := sampleGroup()
	raw, err := json.Marshal(want)
	require.NoError(t, err)

	client := &stubGroupClient{}
	cache := &stubCache{getFn: func(_ context.Context, key string) ([]byte, bool, error) {
		assert.Equal(t, keys.GroupInfo("g1"), key)
		return raw, true, nil
	}}
	svc := groupinfo.NewService(cache, client)

	got, err := svc.GetGroupInfo(context.Background(), "g1")
	require.NoError(t, err)
	assert.Equal(t, want, got)
	assert.Equal(t, 0, client.configCalls)
}

func TestGetGroupInfo_CacheHit_ProtoJSONEnumNames(t *testing.T) {
	raw := []byte(`{
		"id":"g1",
		"name":"team",
		"ownerId":"u1",
		"createdBy":"u1",
		"membersCount":2,
		"adminsCount":1,
		"maxMembers":256,
		"version":3,
		"createdAt":"2026-09-06T12:34:56.789Z",
		"updatedAt":"2026-09-06T12:34:56.789Z",
		"groupSettings":{
			"groupId":"g1",
			"joinPolicy":"INVITE_ONLY",
			"sendNewMessages":true
		}
	}`)
	client := &stubGroupClient{}
	cache := &stubCache{getFn: func(context.Context, string) ([]byte, bool, error) {
		return raw, true, nil
	}}
	svc := groupinfo.NewService(cache, client)

	got, err := svc.GetGroupInfo(context.Background(), "g1")
	require.NoError(t, err)
	assert.Equal(t, "g1", got.ID)
	assert.Equal(t, "team", got.Name)
	assert.Equal(t, group.JoinPolicyInviteOnly, got.Settings.JoinPolicy)
	assert.Equal(t, 0, client.configCalls)
}

func TestGetGroupInfo_CacheMiss_FallsThroughToGRPC(t *testing.T) {
	want := sampleGroup()
	client := &stubGroupClient{
		configFn: func(_ context.Context, groupID string) (group.Group, error) {
			assert.Equal(t, "g1", groupID)
			return want, nil
		},
	}
	svc := groupinfo.NewService(&stubCache{}, client)

	got, err := svc.GetGroupInfo(context.Background(), "g1")
	require.NoError(t, err)
	assert.Equal(t, want, got)
	assert.Equal(t, 1, client.configCalls)
}

func TestGetGroupInfo_CacheError_FallsThroughToGRPC(t *testing.T) {
	want := sampleGroup()
	client := &stubGroupClient{
		configFn: func(context.Context, string) (group.Group, error) {
			return want, nil
		},
	}
	cache := &stubCache{getFn: func(context.Context, string) ([]byte, bool, error) {
		return nil, false, errors.New("redis down")
	}}
	svc := groupinfo.NewService(cache, client)

	got, err := svc.GetGroupInfo(context.Background(), "g1")
	require.NoError(t, err)
	assert.Equal(t, want, got)
}

func TestGetGroupInfo_BadJSON_FallsThroughToGRPC(t *testing.T) {
	want := sampleGroup()
	client := &stubGroupClient{
		configFn: func(context.Context, string) (group.Group, error) {
			return want, nil
		},
	}
	cache := &stubCache{getFn: func(context.Context, string) ([]byte, bool, error) {
		return []byte("not-json"), true, nil
	}}
	svc := groupinfo.NewService(cache, client)

	got, err := svc.GetGroupInfo(context.Background(), "g1")
	require.NoError(t, err)
	assert.Equal(t, want, got)
}

func TestGetGroupInfo_GRPCError_Propagates(t *testing.T) {
	wantErr := errors.New("upstream down")
	client := &stubGroupClient{
		configFn: func(context.Context, string) (group.Group, error) {
			return group.Group{}, wantErr
		},
	}
	svc := groupinfo.NewService(&stubCache{}, client)

	_, err := svc.GetGroupInfo(context.Background(), "g1")
	assert.ErrorIs(t, err, wantErr)
}

func TestGetGroupMemberIDs_EmptyGroupID_ReturnsErrEmptyGroupID(t *testing.T) {
	svc := groupinfo.NewService(&stubCache{}, &stubGroupClient{})
	_, err := svc.GetGroupMemberIDs(context.Background(), "", "")
	assert.ErrorIs(t, err, groupinfo.ErrEmptyGroupID)
}

func TestGetGroupMemberIDs_CacheHit_SkipsGRPC(t *testing.T) {
	client := &stubGroupClient{}
	cache := &stubCache{
		existsFn: func(_ context.Context, key string) (bool, error) {
			assert.Equal(t, keys.GroupMembers("g1"), key)
			return true, nil
		},
		hGetAllFn: func(_ context.Context, key string) (map[string]string, error) {
			assert.Equal(t, keys.GroupMembers("g1"), key)
			return map[string]string{
				"u1": `{"role":1,"joinedAt":"2026-09-06T12:34:56.789Z","customTitle":"owner"}`,
				"u2": `{"role":3,"joinedAt":"2026-09-06T12:34:56.789Z","customTitle":""}`,
			}, nil
		},
	}
	svc := groupinfo.NewService(cache, client)

	got, err := svc.GetGroupMemberIDs(context.Background(), "g1", "")
	require.NoError(t, err)
	assert.ElementsMatch(t, []string{"u1", "u2"}, got)
	assert.Equal(t, 0, client.membersCalls)
}

func TestGetGroupMemberIDs_CacheHitEmptyHash_SkipsGRPC(t *testing.T) {
	client := &stubGroupClient{}
	cache := &stubCache{
		existsFn: func(context.Context, string) (bool, error) { return true, nil },
		hGetAllFn: func(context.Context, string) (map[string]string, error) {
			return map[string]string{}, nil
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
		membersFn: func(_ context.Context, groupID string) (group.MemberList, error) {
			assert.Equal(t, "g1", groupID)
			return group.MemberList{
				Members: []group.Member{
					{UserID: "u1", Role: group.MemberRoleOwner},
					{UserID: "u2", Role: group.MemberRoleMember},
				},
				TotalCount: 2,
			}, nil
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
		membersFn: func(context.Context, string) (group.MemberList, error) {
			return group.MemberList{
				Members: []group.Member{{UserID: "u1"}},
			}, nil
		},
	}
	cache := &stubCache{
		existsFn: func(context.Context, string) (bool, error) {
			return false, errors.New("redis down")
		},
	}
	svc := groupinfo.NewService(cache, client)

	got, err := svc.GetGroupMemberIDs(context.Background(), "g1", "")
	require.NoError(t, err)
	assert.Equal(t, []string{"u1"}, got)
	assert.Equal(t, 1, client.membersCalls)
}

func TestGetGroupMemberIDs_HGetAllError_FallsThroughToGRPC(t *testing.T) {
	client := &stubGroupClient{
		membersFn: func(context.Context, string) (group.MemberList, error) {
			return group.MemberList{
				Members: []group.Member{{UserID: "u1"}},
			}, nil
		},
	}
	cache := &stubCache{
		existsFn: func(context.Context, string) (bool, error) { return true, nil },
		hGetAllFn: func(context.Context, string) (map[string]string, error) {
			return nil, errors.New("redis down")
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
		membersFn: func(context.Context, string) (group.MemberList, error) {
			return group.MemberList{}, wantErr
		},
	}
	svc := groupinfo.NewService(&stubCache{}, client)

	_, err := svc.GetGroupMemberIDs(context.Background(), "g1", "")
	assert.ErrorIs(t, err, wantErr)
}

func TestGetGroupMemberIDs_ExcludeUserID(t *testing.T) {
	cache := &stubCache{
		existsFn: func(context.Context, string) (bool, error) { return true, nil },
		hGetAllFn: func(context.Context, string) (map[string]string, error) {
			return map[string]string{
				"u1": `{}`,
				"u2": `{}`,
				"u3": `{}`,
			}, nil
		},
	}
	svc := groupinfo.NewService(cache, &stubGroupClient{})

	got, err := svc.GetGroupMemberIDs(context.Background(), "g1", "u2")
	require.NoError(t, err)
	assert.ElementsMatch(t, []string{"u1", "u3"}, got)
}

func TestListUserActiveGroups_EmptyUserID_ReturnsErrEmptyUserID(t *testing.T) {
	svc := groupinfo.NewService(&stubCache{}, &stubGroupClient{})
	_, err := svc.ListUserActiveGroups(context.Background(), "")
	assert.ErrorIs(t, err, groupinfo.ErrEmptyUserID)
}

func TestListUserActiveGroups_CacheHit_SkipsGRPC(t *testing.T) {
	client := &stubGroupClient{}
	cache := &stubCache{
		existsFn: func(_ context.Context, key string) (bool, error) {
			assert.Equal(t, keys.UserActiveGroups("u1"), key)
			return true, nil
		},
		sMembersFn: func(_ context.Context, key string) ([]string, error) {
			assert.Equal(t, keys.UserActiveGroups("u1"), key)
			return []string{"g1", "g2"}, nil
		},
	}
	svc := groupinfo.NewService(cache, client)

	got, err := svc.ListUserActiveGroups(context.Background(), "u1")
	require.NoError(t, err)
	assert.Equal(t, []string{"g1", "g2"}, got)
	assert.Equal(t, 0, client.activeCalls)
}

func TestListUserActiveGroups_CacheHitEmptySentinel_SkipsGRPC(t *testing.T) {
	client := &stubGroupClient{}
	cache := &stubCache{
		existsFn: func(context.Context, string) (bool, error) { return true, nil },
		sMembersFn: func(context.Context, string) ([]string, error) {
			return []string{keys.UserActiveGroupsEmptySentinel}, nil
		},
	}
	svc := groupinfo.NewService(cache, client)

	got, err := svc.ListUserActiveGroups(context.Background(), "u1")
	require.NoError(t, err)
	assert.Empty(t, got)
	assert.NotNil(t, got)
	assert.Equal(t, 0, client.activeCalls)
}

func TestListUserActiveGroups_CacheHitFiltersSentinelAmongGroups(t *testing.T) {
	client := &stubGroupClient{}
	cache := &stubCache{
		existsFn: func(context.Context, string) (bool, error) { return true, nil },
		sMembersFn: func(context.Context, string) ([]string, error) {
			return []string{"g1", keys.UserActiveGroupsEmptySentinel, "g2"}, nil
		},
	}
	svc := groupinfo.NewService(cache, client)

	got, err := svc.ListUserActiveGroups(context.Background(), "u1")
	require.NoError(t, err)
	assert.Equal(t, []string{"g1", "g2"}, got)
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
		existsFn: func(context.Context, string) (bool, error) {
			return false, errors.New("redis down")
		},
	}
	svc := groupinfo.NewService(cache, client)

	got, err := svc.ListUserActiveGroups(context.Background(), "u1")
	require.NoError(t, err)
	assert.Equal(t, []string{"g1"}, got)
	assert.Equal(t, 1, client.activeCalls)
}

func TestListUserActiveGroups_SMembersError_FallsThroughToGRPC(t *testing.T) {
	client := &stubGroupClient{
		activeFn: func(context.Context, string) ([]string, error) {
			return []string{"g1"}, nil
		},
	}
	cache := &stubCache{
		existsFn: func(context.Context, string) (bool, error) { return true, nil },
		sMembersFn: func(context.Context, string) ([]string, error) {
			return nil, errors.New("redis down")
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

func TestIsUserInGroup_EmptyIDs(t *testing.T) {
	svc := groupinfo.NewService(&stubCache{}, &stubGroupClient{})
	_, err := svc.IsUserInGroup(context.Background(), "", "g1")
	assert.ErrorIs(t, err, groupinfo.ErrEmptyUserID)
	_, err = svc.IsUserInGroup(context.Background(), "u1", "")
	assert.ErrorIs(t, err, groupinfo.ErrEmptyGroupID)
}

func TestIsUserInGroup_SIsMember_OnlyUserActiveGroups(t *testing.T) {
	client := &stubGroupClient{}
	cache := &stubCache{
		sIsMemberFn: func(_ context.Context, key, member string) (bool, error) {
			assert.Equal(t, keys.UserActiveGroups("u1"), key)
			assert.Equal(t, "g1", member)
			return true, nil
		},
	}
	svc := groupinfo.NewService(cache, client)

	ok, err := svc.IsUserInGroup(context.Background(), "u1", "g1")
	require.NoError(t, err)
	assert.True(t, ok)
	assert.Equal(t, 0, client.activeCalls)
	assert.Equal(t, 0, client.membersCalls)
	assert.Equal(t, 0, client.configCalls)
}

func TestIsUserInGroup_NotMember_ReturnsFalse(t *testing.T) {
	cache := &stubCache{
		sIsMemberFn: func(context.Context, string, string) (bool, error) {
			return false, nil
		},
	}
	svc := groupinfo.NewService(cache, &stubGroupClient{})

	ok, err := svc.IsUserInGroup(context.Background(), "u1", "g1")
	require.NoError(t, err)
	assert.False(t, ok)
}

func TestIsUserInGroup_CacheError_Propagates(t *testing.T) {
	wantErr := errors.New("redis down")
	cache := &stubCache{
		sIsMemberFn: func(context.Context, string, string) (bool, error) {
			return false, wantErr
		},
	}
	svc := groupinfo.NewService(cache, &stubGroupClient{})

	_, err := svc.IsUserInGroup(context.Background(), "u1", "g1")
	assert.ErrorIs(t, err, wantErr)
}
