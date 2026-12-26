package identify

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"socket-gateway-service/internal/domain/event"
	"socket-gateway-service/internal/domain/group"
	"socket-gateway-service/internal/domain/groupmessaging"
	"socket-gateway-service/internal/domain/response"
	"socket-gateway-service/internal/domain/routing"
)

const testGroupVersion = "c232ab00-9414-11ec-b3c8-9f6bdeced846"

type stubGroups struct {
	version      string
	versionErr   error
	groups       []group.UserGroup
	listErr      error
	versionCalls int
	listCalls    int
}

func (g *stubGroups) GetGroupMemberIDs(context.Context, string, string) ([]string, error) {
	return nil, errors.New("unused")
}

func (g *stubGroups) ListUserGroups(context.Context, string) ([]group.UserGroup, error) {
	g.listCalls++
	return g.groups, g.listErr
}

func (g *stubGroups) GetUserGroupsVersion(context.Context, string) (string, error) {
	g.versionCalls++
	if g.versionErr != nil {
		return "", g.versionErr
	}
	if g.version != "" {
		return g.version, nil
	}
	return testGroupVersion, nil
}

func (g *stubGroups) ListUserActiveGroups(context.Context, string) ([]string, error) {
	return nil, errors.New("unused")
}

type stubDispatch struct {
	emits []any
	err   error
}

func (d *stubDispatch) EmitLocal(_ context.Context, _ string, payload any) error {
	d.emits = append(d.emits, payload)
	return d.err
}
func (d *stubDispatch) EmitLocalChecked(_ context.Context, _ string, payload any) (bool, error) {
	return true, nil
}
func (d *stubDispatch) RouteToDevice(context.Context, string, string, any) error { return nil }
func (d *stubDispatch) RouteToUser(context.Context, string, any) error           { return nil }
func (d *stubDispatch) RouteToUsers(context.Context, []string, any) error        { return nil }
func (d *stubDispatch) Route(context.Context, routing.OutboundMessage) (routing.DeliveryOutcome, error) {
	return routing.DeliveryOutcome{}, nil
}

func TestSyncUserGroups_NoClientVersion_FetchesAndEmits(t *testing.T) {
	groups := &stubGroups{groups: []group.UserGroup{{
		GroupID: "g1", IsActive: true, CreatedBy: "u9", JoinedAt: "2026-01-02T03:04:05Z",
	}}}
	dispatch := &stubDispatch{}
	h := &Handler{groups: groups, dispatch: dispatch}

	h.syncUserGroups(context.Background(), "sock-1", "u1", "")

	assert.Equal(t, 1, groups.versionCalls)
	assert.Equal(t, 1, groups.listCalls)
	require.Len(t, dispatch.emits, 1)
	env, ok := dispatch.emits[0].(response.ResponsePayload[groupmessaging.UserGroupsAckData])
	require.True(t, ok)
	assert.Equal(t, event.ListUserGroupsAck, env.Event)
	assert.Equal(t, testGroupVersion, env.Data.Version)
	assert.True(t, env.Data.Synced)
	assert.Equal(t, []groupmessaging.UserGroupAckEntry{{
		GroupID: "g1", IsActive: true, CreatedBy: "u9", JoinedAt: "2026-01-02T03:04:05Z",
	}}, env.Data.Groups)
}

func TestSyncUserGroups_VersionMatch_SkipsList(t *testing.T) {
	groups := &stubGroups{
		version: testGroupVersion,
		groups:  []group.UserGroup{{GroupID: "g1", IsActive: true}},
	}
	dispatch := &stubDispatch{}
	h := &Handler{groups: groups, dispatch: dispatch}

	h.syncUserGroups(context.Background(), "sock-1", "u1", testGroupVersion)

	assert.Equal(t, 1, groups.versionCalls)
	assert.Equal(t, 0, groups.listCalls)
	require.Len(t, dispatch.emits, 1)
	env, ok := dispatch.emits[0].(response.ResponsePayload[groupmessaging.UserGroupsAckData])
	require.True(t, ok)
	assert.Equal(t, testGroupVersion, env.Data.Version)
	assert.False(t, env.Data.Synced)
	assert.Nil(t, env.Data.Groups)
}

func TestSyncUserGroups_VersionMismatch_FetchesList(t *testing.T) {
	const clientVersion = "a1b2c3d4-9414-11ec-b3c8-9f6bdeced846"
	groups := &stubGroups{
		version: testGroupVersion,
		groups: []group.UserGroup{{
			GroupID: "g9", IsActive: false, CreatedBy: "u8", JoinedAt: "2026-02-03T04:05:06Z",
		}},
	}
	dispatch := &stubDispatch{}
	h := &Handler{groups: groups, dispatch: dispatch}

	h.syncUserGroups(context.Background(), "sock-1", "u1", clientVersion)

	assert.Equal(t, 1, groups.listCalls)
	require.Len(t, dispatch.emits, 1)
	env, ok := dispatch.emits[0].(response.ResponsePayload[groupmessaging.UserGroupsAckData])
	require.True(t, ok)
	assert.Equal(t, testGroupVersion, env.Data.Version)
	assert.True(t, env.Data.Synced)
	assert.Equal(t, []groupmessaging.UserGroupAckEntry{{
		GroupID: "g9", IsActive: false, CreatedBy: "u8", JoinedAt: "2026-02-03T04:05:06Z",
	}}, env.Data.Groups)
}

func TestSyncUserGroups_VersionError_NoEmit(t *testing.T) {
	groups := &stubGroups{versionErr: errors.New("down")}
	dispatch := &stubDispatch{}
	h := &Handler{groups: groups, dispatch: dispatch}

	h.syncUserGroups(context.Background(), "sock-1", "u1", "")

	assert.Equal(t, 0, groups.listCalls)
	assert.Empty(t, dispatch.emits)
}

func TestSyncUserGroups_ListError_NoEmit(t *testing.T) {
	groups := &stubGroups{listErr: errors.New("down")}
	dispatch := &stubDispatch{}
	h := &Handler{groups: groups, dispatch: dispatch}

	h.syncUserGroups(context.Background(), "sock-1", "u1", "")

	assert.Equal(t, 1, groups.listCalls)
	assert.Empty(t, dispatch.emits)
}
