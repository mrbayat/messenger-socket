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
	configFn    func(ctx context.Context, groupID string) (group.Group, error)
	configCalls int
}

func (c *stubGroupClient) GetGroupConfig(ctx context.Context, groupID string) (group.Group, error) {
	c.configCalls++
	if c.configFn != nil {
		return c.configFn(ctx, groupID)
	}
	return group.Group{}, nil
}

func (c *stubGroupClient) GetGroupMembers(context.Context, string) (group.MemberList, error) {
	return group.MemberList{}, nil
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
