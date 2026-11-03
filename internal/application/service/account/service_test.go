package account_test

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
	"socket-gateway-service/internal/application/service/account"
	domainaccount "socket-gateway-service/internal/domain/account"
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
	getFn     func(ctx context.Context, key string) ([]byte, bool, error)
	getManyFn func(ctx context.Context, keys []string) (map[string][]byte, error)
}

func (c *stubCache) Get(ctx context.Context, key string) ([]byte, bool, error) {
	if c.getFn != nil {
		return c.getFn(ctx, key)
	}
	return c.noopCache.Get(ctx, key)
}

func (c *stubCache) GetMany(ctx context.Context, ks []string) (map[string][]byte, error) {
	if c.getManyFn != nil {
		return c.getManyFn(ctx, ks)
	}
	return c.noopCache.GetMany(ctx, ks)
}

type stubAccountClient struct {
	privacyFn      func(ctx context.Context, userID string) (domainaccount.UserPrivacySettings, error)
	notificationFn func(ctx context.Context, userID string) (domainaccount.UserNotificationSettings, error)
	privacyManyFn  func(ctx context.Context, userIDs []string) (map[string]domainaccount.UserPrivacySettings, error)
	privacyCalls   int
	notifCalls     int
	manyCalls      int
}

func (c *stubAccountClient) GetUserPrivacySettings(ctx context.Context, userID string) (domainaccount.UserPrivacySettings, error) {
	c.privacyCalls++
	if c.privacyFn != nil {
		return c.privacyFn(ctx, userID)
	}
	return domainaccount.UserPrivacySettings{}, nil
}

func (c *stubAccountClient) GetUserNotificationSettings(ctx context.Context, userID string) (domainaccount.UserNotificationSettings, error) {
	c.notifCalls++
	if c.notificationFn != nil {
		return c.notificationFn(ctx, userID)
	}
	return domainaccount.UserNotificationSettings{}, nil
}

func (c *stubAccountClient) GetUsersPrivacySettings(ctx context.Context, userIDs []string) (map[string]domainaccount.UserPrivacySettings, error) {
	c.manyCalls++
	if c.privacyManyFn != nil {
		return c.privacyManyFn(ctx, userIDs)
	}
	return map[string]domainaccount.UserPrivacySettings{}, nil
}

func TestGetUserPrivacySettings_EmptyUserID_ReturnsErrEmptyUserID(t *testing.T) {
	svc := account.NewService(&stubCache{}, &stubAccountClient{})
	_, err := svc.GetUserPrivacySettings(context.Background(), "")
	assert.ErrorIs(t, err, account.ErrEmptyUserID)
}

func TestGetUserPrivacySettings_CacheHit_SkipsGRPC(t *testing.T) {
	want := domainaccount.UserPrivacySettings{LastSeenVisibility: domainaccount.VisibilityContacts}
	raw, err := json.Marshal(want)
	require.NoError(t, err)

	client := &stubAccountClient{}
	cache := &stubCache{getFn: func(_ context.Context, key string) ([]byte, bool, error) {
		assert.Equal(t, keys.AccountPrivacy("u1"), key)
		return raw, true, nil
	}}
	svc := account.NewService(cache, client)

	got, err := svc.GetUserPrivacySettings(context.Background(), "u1")
	require.NoError(t, err)
	assert.Equal(t, want, got)
	assert.Equal(t, 0, client.privacyCalls)
}

func TestGetUserPrivacySettings_CacheMiss_FallsThroughToGRPC(t *testing.T) {
	want := domainaccount.UserPrivacySettings{LastSeenVisibility: domainaccount.VisibilityEveryone}
	client := &stubAccountClient{
		privacyFn: func(_ context.Context, userID string) (domainaccount.UserPrivacySettings, error) {
			assert.Equal(t, "u1", userID)
			return want, nil
		},
	}
	svc := account.NewService(&stubCache{}, client)

	got, err := svc.GetUserPrivacySettings(context.Background(), "u1")
	require.NoError(t, err)
	assert.Equal(t, want, got)
	assert.Equal(t, 1, client.privacyCalls)
}

func TestGetUserPrivacySettings_CacheError_FallsThroughToGRPC(t *testing.T) {
	want := domainaccount.UserPrivacySettings{LastSeenVisibility: domainaccount.VisibilityNobody}
	client := &stubAccountClient{
		privacyFn: func(context.Context, string) (domainaccount.UserPrivacySettings, error) {
			return want, nil
		},
	}
	cache := &stubCache{getFn: func(context.Context, string) ([]byte, bool, error) {
		return nil, false, errors.New("redis down")
	}}
	svc := account.NewService(cache, client)

	got, err := svc.GetUserPrivacySettings(context.Background(), "u1")
	require.NoError(t, err)
	assert.Equal(t, want, got)
}

func TestGetUserPrivacySettings_BadJSON_FallsThroughToGRPC(t *testing.T) {
	want := domainaccount.UserPrivacySettings{LastSeenVisibility: domainaccount.VisibilityEveryone}
	client := &stubAccountClient{
		privacyFn: func(context.Context, string) (domainaccount.UserPrivacySettings, error) {
			return want, nil
		},
	}
	cache := &stubCache{getFn: func(context.Context, string) ([]byte, bool, error) {
		return []byte("not-json"), true, nil
	}}
	svc := account.NewService(cache, client)

	got, err := svc.GetUserPrivacySettings(context.Background(), "u1")
	require.NoError(t, err)
	assert.Equal(t, want, got)
}

func TestGetUserNotificationSettings_EmptyUserID_ReturnsErr(t *testing.T) {
	svc := account.NewService(&stubCache{}, &stubAccountClient{})
	_, err := svc.GetUserNotificationSettings(context.Background(), "")
	assert.ErrorIs(t, err, account.ErrEmptyUserID)
}

func TestGetUserNotificationSettings_CacheHit_SkipsGRPC(t *testing.T) {
	want := domainaccount.UserNotificationSettings{PushNotificationsEnabled: true}
	raw, err := json.Marshal(want)
	require.NoError(t, err)
	client := &stubAccountClient{}
	cache := &stubCache{getFn: func(context.Context, string) ([]byte, bool, error) {
		return raw, true, nil
	}}
	svc := account.NewService(cache, client)

	got, err := svc.GetUserNotificationSettings(context.Background(), "u1")
	require.NoError(t, err)
	assert.Equal(t, want, got)
	assert.Equal(t, 0, client.notifCalls)
}

func TestGetUsersPrivacySettingsMany_EmptyInput_NoIO(t *testing.T) {
	client := &stubAccountClient{}
	cache := &stubCache{getManyFn: func(context.Context, []string) (map[string][]byte, error) {
		t.Fatal("GetMany should not be called")
		return nil, nil
	}}
	svc := account.NewService(cache, client)

	got, err := svc.GetUsersPrivacySettingsMany(context.Background(), nil)
	require.NoError(t, err)
	require.NotNil(t, got)
	assert.Empty(t, got)
	assert.Equal(t, 0, client.manyCalls)
}

func TestGetUsersPrivacySettingsMany_AllCacheHits_SkipsGRPC(t *testing.T) {
	ps := domainaccount.UserPrivacySettings{LastSeenVisibility: domainaccount.VisibilityContacts}
	raw, err := json.Marshal(ps)
	require.NoError(t, err)
	client := &stubAccountClient{}
	cache := &stubCache{getManyFn: func(_ context.Context, ks []string) (map[string][]byte, error) {
		out := make(map[string][]byte, len(ks))
		for _, k := range ks {
			out[k] = raw
		}
		return out, nil
	}}
	svc := account.NewService(cache, client)

	got, err := svc.GetUsersPrivacySettingsMany(context.Background(), []string{"a", "b"})
	require.NoError(t, err)
	assert.Equal(t, ps, got["a"])
	assert.Equal(t, ps, got["b"])
	assert.Equal(t, 0, client.manyCalls)
}

func TestGetUsersPrivacySettingsMany_PartialMiss_FetchesMissesOnly(t *testing.T) {
	hit := domainaccount.UserPrivacySettings{LastSeenVisibility: domainaccount.VisibilityEveryone}
	miss := domainaccount.UserPrivacySettings{LastSeenVisibility: domainaccount.VisibilityNobody}
	hitRaw, err := json.Marshal(hit)
	require.NoError(t, err)

	client := &stubAccountClient{
		privacyManyFn: func(_ context.Context, userIDs []string) (map[string]domainaccount.UserPrivacySettings, error) {
			assert.Equal(t, []string{"b"}, userIDs)
			return map[string]domainaccount.UserPrivacySettings{"b": miss}, nil
		},
	}
	cache := &stubCache{getManyFn: func(_ context.Context, ks []string) (map[string][]byte, error) {
		return map[string][]byte{ks[0]: hitRaw}, nil
	}}
	svc := account.NewService(cache, client)

	got, err := svc.GetUsersPrivacySettingsMany(context.Background(), []string{"a", "b"})
	require.NoError(t, err)
	assert.Equal(t, hit, got["a"])
	assert.Equal(t, miss, got["b"])
	assert.Equal(t, 1, client.manyCalls)
}

func TestGetUsersPrivacySettingsMany_CacheError_FallsThroughForAll(t *testing.T) {
	want := domainaccount.UserPrivacySettings{LastSeenVisibility: domainaccount.VisibilityEveryone}
	client := &stubAccountClient{
		privacyManyFn: func(_ context.Context, userIDs []string) (map[string]domainaccount.UserPrivacySettings, error) {
			assert.Equal(t, []string{"a", "b"}, userIDs)
			return map[string]domainaccount.UserPrivacySettings{"a": want, "b": want}, nil
		},
	}
	cache := &stubCache{getManyFn: func(context.Context, []string) (map[string][]byte, error) {
		return nil, errors.New("redis down")
	}}
	svc := account.NewService(cache, client)

	got, err := svc.GetUsersPrivacySettingsMany(context.Background(), []string{"a", "b"})
	require.NoError(t, err)
	assert.Equal(t, want, got["a"])
	assert.Equal(t, want, got["b"])
}

func TestGetUsersPrivacySettingsMany_GRPCError_Propagates(t *testing.T) {
	boom := errors.New("grpc unavailable")
	client := &stubAccountClient{
		privacyManyFn: func(context.Context, []string) (map[string]domainaccount.UserPrivacySettings, error) {
			return nil, boom
		},
	}
	svc := account.NewService(&stubCache{}, client)

	_, err := svc.GetUsersPrivacySettingsMany(context.Background(), []string{"a"})
	assert.ErrorIs(t, err, boom)
}

func privacyWith(readReceipts bool) domainaccount.UserPrivacySettings {
	return domainaccount.UserPrivacySettings{ReadReceiptsEnabled: readReceipts}
}

func TestReadReceiptsEnabledForBoth(t *testing.T) {
	cases := []struct {
		name             string
		sender, receiver bool
		want             bool
	}{
		{"both enabled", true, true, true},
		{"sender disabled", false, true, false},
		{"receiver disabled", true, false, false},
		{"both disabled", false, false, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			client := &stubAccountClient{
				privacyManyFn: func(context.Context, []string) (map[string]domainaccount.UserPrivacySettings, error) {
					return map[string]domainaccount.UserPrivacySettings{
						"sender":   privacyWith(tc.sender),
						"receiver": privacyWith(tc.receiver),
					}, nil
				},
			}
			svc := account.NewService(&stubCache{}, client)

			got, err := svc.ReadReceiptsEnabledForBoth(context.Background(), "sender", "receiver")
			require.NoError(t, err)
			assert.Equal(t, tc.want, got)
		})
	}
}

func TestReadReceiptsEnabledForBoth_OneBatchedCacheReadThenGRPCForMissesOnly(t *testing.T) {
	hitRaw, err := json.Marshal(privacyWith(true))
	require.NoError(t, err)

	var getManyCalls int
	cache := &stubCache{getManyFn: func(_ context.Context, ks []string) (map[string][]byte, error) {
		getManyCalls++
		assert.Equal(t, []string{keys.AccountPrivacy("sender"), keys.AccountPrivacy("receiver")}, ks)
		return map[string][]byte{keys.AccountPrivacy("sender"): hitRaw}, nil
	}}
	client := &stubAccountClient{
		privacyManyFn: func(_ context.Context, userIDs []string) (map[string]domainaccount.UserPrivacySettings, error) {
			assert.Equal(t, []string{"receiver"}, userIDs)
			return map[string]domainaccount.UserPrivacySettings{"receiver": privacyWith(false)}, nil
		},
	}
	svc := account.NewService(cache, client)

	got, err := svc.ReadReceiptsEnabledForBoth(context.Background(), "sender", "receiver")
	require.NoError(t, err)
	assert.False(t, got)
	assert.Equal(t, 1, getManyCalls, "both users in one pipelined read")
	assert.Equal(t, 1, client.manyCalls)
	assert.Zero(t, client.privacyCalls, "never the per-user read")
}

func TestReadReceiptsEnabledForBoth_AllCacheHits_SkipsGRPC(t *testing.T) {
	raw, err := json.Marshal(privacyWith(true))
	require.NoError(t, err)
	cache := &stubCache{getManyFn: func(_ context.Context, ks []string) (map[string][]byte, error) {
		out := make(map[string][]byte, len(ks))
		for _, k := range ks {
			out[k] = raw
		}
		return out, nil
	}}
	client := &stubAccountClient{}
	svc := account.NewService(cache, client)

	got, err := svc.ReadReceiptsEnabledForBoth(context.Background(), "sender", "receiver")
	require.NoError(t, err)
	assert.True(t, got)
	assert.Zero(t, client.manyCalls)
}

func TestReadReceiptsEnabledForBoth_SelfChatReadsUserOnce(t *testing.T) {
	cache := &stubCache{getManyFn: func(_ context.Context, ks []string) (map[string][]byte, error) {
		assert.Equal(t, []string{keys.AccountPrivacy("me")}, ks)
		return map[string][]byte{}, nil
	}}
	client := &stubAccountClient{
		privacyManyFn: func(_ context.Context, userIDs []string) (map[string]domainaccount.UserPrivacySettings, error) {
			assert.Equal(t, []string{"me"}, userIDs)
			return map[string]domainaccount.UserPrivacySettings{"me": privacyWith(false)}, nil
		},
	}
	svc := account.NewService(cache, client)

	got, err := svc.ReadReceiptsEnabledForBoth(context.Background(), "me", "me")
	require.NoError(t, err)
	assert.False(t, got)
}

func TestReadReceiptsEnabledForBoth_MissingFromAnswerDefaultsEnabled(t *testing.T) {
	client := &stubAccountClient{
		privacyManyFn: func(context.Context, []string) (map[string]domainaccount.UserPrivacySettings, error) {
			return map[string]domainaccount.UserPrivacySettings{"sender": privacyWith(true)}, nil
		},
	}
	svc := account.NewService(&stubCache{}, client)

	got, err := svc.ReadReceiptsEnabledForBoth(context.Background(), "sender", "receiver")
	require.NoError(t, err)
	assert.True(t, got)
}

func TestReadReceiptsEnabledForBoth_EmptyIDs_NoIO(t *testing.T) {
	cache := &stubCache{getManyFn: func(context.Context, []string) (map[string][]byte, error) {
		t.Fatal("GetMany should not be called")
		return nil, nil
	}}
	client := &stubAccountClient{}
	svc := account.NewService(cache, client)

	for _, ids := range [][2]string{{"", "receiver"}, {"sender", ""}, {"", ""}} {
		got, err := svc.ReadReceiptsEnabledForBoth(context.Background(), ids[0], ids[1])
		assert.ErrorIs(t, err, account.ErrEmptyUserID)
		assert.False(t, got)
	}
	assert.Zero(t, client.manyCalls)
}

func TestReadReceiptsEnabledForBoth_GRPCError_Propagates(t *testing.T) {
	boom := errors.New("grpc unavailable")
	client := &stubAccountClient{
		privacyManyFn: func(context.Context, []string) (map[string]domainaccount.UserPrivacySettings, error) {
			return nil, boom
		},
	}
	svc := account.NewService(&stubCache{}, client)

	got, err := svc.ReadReceiptsEnabledForBoth(context.Background(), "sender", "receiver")
	assert.ErrorIs(t, err, boom)
	assert.False(t, got)
}

func TestPushNotificationsDisabled_FromGRPC(t *testing.T) {
	for name, tc := range map[string]struct {
		enabled      bool
		wantDisabled bool
	}{
		"push enabled":  {enabled: true, wantDisabled: false},
		"push disabled": {enabled: false, wantDisabled: true},
	} {
		t.Run(name, func(t *testing.T) {
			client := &stubAccountClient{
				notificationFn: func(context.Context, string) (domainaccount.UserNotificationSettings, error) {
					return domainaccount.UserNotificationSettings{PushNotificationsEnabled: tc.enabled}, nil
				},
			}
			svc := account.NewService(&stubCache{}, client)

			disabled, err := svc.PushNotificationsDisabled(context.Background(), "u1")
			require.NoError(t, err)
			assert.Equal(t, tc.wantDisabled, disabled)
			assert.Equal(t, 1, client.notifCalls)
		})
	}
}

func TestPushNotificationsDisabled_CacheHit_SkipsGRPC(t *testing.T) {
	raw, err := json.Marshal(map[string]any{"userId": "u1", "pushNotificationsEnabled": false})
	require.NoError(t, err)
	client := &stubAccountClient{}
	cache := &stubCache{getFn: func(context.Context, string) ([]byte, bool, error) {
		return raw, true, nil
	}}
	svc := account.NewService(cache, client)

	disabled, err := svc.PushNotificationsDisabled(context.Background(), "u1")
	require.NoError(t, err)
	assert.True(t, disabled, "camelCase JSON written by user-account-service decodes into the domain struct")
	assert.Equal(t, 0, client.notifCalls)
}

func TestPushNotificationsDisabled_UpstreamError_Propagates(t *testing.T) {
	boom := errors.New("upstream")
	client := &stubAccountClient{
		notificationFn: func(context.Context, string) (domainaccount.UserNotificationSettings, error) {
			return domainaccount.UserNotificationSettings{}, boom
		},
	}
	svc := account.NewService(&stubCache{}, client)

	disabled, err := svc.PushNotificationsDisabled(context.Background(), "u1")
	assert.ErrorIs(t, err, boom)
	assert.False(t, disabled)
}

func TestPushNotificationsDisabled_EmptyUserID_ReturnsErr(t *testing.T) {
	client := &stubAccountClient{}
	svc := account.NewService(&stubCache{}, client)

	_, err := svc.PushNotificationsDisabled(context.Background(), "")
	assert.ErrorIs(t, err, account.ErrEmptyUserID)
	assert.Equal(t, 0, client.notifCalls)
}

func TestLastSeenVisibilityClosed_FromGRPC(t *testing.T) {
	for name, tc := range map[string]struct {
		visibility domainaccount.Visibility
		wantClosed bool
	}{
		"nobody closed":      {visibility: domainaccount.VisibilityNobody, wantClosed: true},
		"everyone open":      {visibility: domainaccount.VisibilityEveryone, wantClosed: false},
		"contacts open":      {visibility: domainaccount.VisibilityContacts, wantClosed: false},
		"empty not closed":   {visibility: domainaccount.Visibility(""), wantClosed: false},
		"unknown not closed": {visibility: domainaccount.Visibility("friends"), wantClosed: false},
	} {
		t.Run(name, func(t *testing.T) {
			client := &stubAccountClient{
				privacyFn: func(context.Context, string) (domainaccount.UserPrivacySettings, error) {
					return domainaccount.UserPrivacySettings{LastSeenVisibility: tc.visibility}, nil
				},
			}
			svc := account.NewService(&stubCache{}, client)

			closed, err := svc.LastSeenVisibilityClosed(context.Background(), "u1")
			require.NoError(t, err)
			assert.Equal(t, tc.wantClosed, closed)
			assert.Equal(t, 1, client.privacyCalls)
		})
	}
}

func TestLastSeenVisibilityClosed_CacheHit_SkipsGRPC(t *testing.T) {
	want := domainaccount.UserPrivacySettings{LastSeenVisibility: domainaccount.VisibilityNobody}
	raw, err := json.Marshal(want)
	require.NoError(t, err)
	client := &stubAccountClient{}
	cache := &stubCache{getFn: func(context.Context, string) ([]byte, bool, error) {
		return raw, true, nil
	}}
	svc := account.NewService(cache, client)

	closed, err := svc.LastSeenVisibilityClosed(context.Background(), "u1")
	require.NoError(t, err)
	assert.True(t, closed)
	assert.Equal(t, 0, client.privacyCalls)
}

func TestLastSeenVisibilityClosed_UpstreamError_Propagates(t *testing.T) {
	boom := errors.New("upstream")
	client := &stubAccountClient{
		privacyFn: func(context.Context, string) (domainaccount.UserPrivacySettings, error) {
			return domainaccount.UserPrivacySettings{}, boom
		},
	}
	svc := account.NewService(&stubCache{}, client)

	closed, err := svc.LastSeenVisibilityClosed(context.Background(), "u1")
	assert.ErrorIs(t, err, boom)
	assert.False(t, closed)
}

func TestLastSeenVisibilityClosed_EmptyUserID_ReturnsErr(t *testing.T) {
	client := &stubAccountClient{}
	svc := account.NewService(&stubCache{}, client)

	_, err := svc.LastSeenVisibilityClosed(context.Background(), "")
	assert.ErrorIs(t, err, account.ErrEmptyUserID)
	assert.Equal(t, 0, client.privacyCalls)
}
