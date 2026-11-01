package getgroupmembersonline_test

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"socket-gateway-service/internal/application/port"
	"socket-gateway-service/internal/application/usecase/getgroupmembersonline"
	"socket-gateway-service/internal/domain/group"
	"socket-gateway-service/internal/domain/presence"
)

type stubGroups struct {
	calls  int
	roster []string
	err    error
}

func (s *stubGroups) GetGroupInfo(context.Context, string) (group.Group, error) {
	return group.Group{}, errors.New("unused")
}

func (s *stubGroups) GetGroupMemberIDs(_ context.Context, _, _ string) ([]string, error) {
	s.calls++
	if s.err != nil {
		return nil, s.err
	}
	return append([]string(nil), s.roster...), nil
}

type stubPresence struct {
	viewer  string
	targets []string
	out     map[string]presence.ResolvedPresence
	err     error
}

func (s *stubPresence) Resolve(context.Context, string, string) (presence.ResolvedPresence, error) {
	return presence.ResolvedPresence{}, errors.New("unused")
}

func (s *stubPresence) ResolveMany(_ context.Context, viewer string, targets []string) (map[string]presence.ResolvedPresence, error) {
	s.viewer = viewer
	s.targets = append([]string(nil), targets...)
	if s.err != nil {
		return nil, s.err
	}
	return s.out, nil
}

func online() presence.ResolvedPresence {
	st := presence.PresenceStatusOnline
	return presence.ResolvedPresence{Status: &st}
}

func offline() presence.ResolvedPresence {
	st := presence.PresenceStatusOffline
	return presence.ResolvedPresence{Status: &st}
}

func TestExecute_CountsVisibleOnlineExcludingSelf(t *testing.T) {
	groups := &stubGroups{roster: []string{"u1", "u2", "u3", "u4"}}
	pres := &stubPresence{out: map[string]presence.ResolvedPresence{
		"u2": online(),
		"u3": offline(),
		"u4": {}, // hidden
	}}
	svc := getgroupmembersonline.NewService(groups, pres)

	got, err := svc.Execute(context.Background(), "u1", "g1")
	require.NoError(t, err)
	assert.False(t, got.NotFound)
	assert.Equal(t, 1, got.OnlineCount)
	assert.Equal(t, "u1", pres.viewer)
	assert.Equal(t, []string{"u2", "u3", "u4"}, pres.targets)
	assert.Equal(t, 1, groups.calls)
}

func TestExecute_NonMember_NotFound(t *testing.T) {
	groups := &stubGroups{roster: []string{"u2", "u3"}}
	svc := getgroupmembersonline.NewService(groups, &stubPresence{})

	got, err := svc.Execute(context.Background(), "u1", "g1")
	require.NoError(t, err)
	assert.True(t, got.NotFound)
	assert.Equal(t, 0, got.OnlineCount)
	assert.Equal(t, 1, groups.calls)
}

func TestExecute_EmptyOthers_ZeroCount(t *testing.T) {
	groups := &stubGroups{roster: []string{"u1"}}
	pres := &stubPresence{out: map[string]presence.ResolvedPresence{}}
	svc := getgroupmembersonline.NewService(groups, pres)

	got, err := svc.Execute(context.Background(), "u1", "g1")
	require.NoError(t, err)
	assert.False(t, got.NotFound)
	assert.Equal(t, 0, got.OnlineCount)
	assert.Empty(t, pres.targets)
	assert.Equal(t, 1, groups.calls)
}

func TestExecute_GroupMiss_NotFound(t *testing.T) {
	groups := &stubGroups{err: port.ErrGRPCNotFound}
	svc := getgroupmembersonline.NewService(groups, &stubPresence{})

	got, err := svc.Execute(context.Background(), "u1", "g1")
	require.NoError(t, err)
	assert.True(t, got.NotFound)
}

func TestExecute_ResolveManyError_Propagates(t *testing.T) {
	groups := &stubGroups{roster: []string{"u1", "u2"}}
	boom := errors.New("presence down")
	svc := getgroupmembersonline.NewService(groups, &stubPresence{err: boom})

	_, err := svc.Execute(context.Background(), "u1", "g1")
	assert.ErrorIs(t, err, boom)
}
