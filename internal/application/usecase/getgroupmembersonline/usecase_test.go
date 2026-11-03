package getgroupmembersonline_test

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"socket-gateway-service/internal/application/usecase/getgroupmembersonline"
	"socket-gateway-service/internal/domain/presence"
)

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

func TestExecute_CountsVisibleOnline(t *testing.T) {
	pres := &stubPresence{out: map[string]presence.ResolvedPresence{
		"u2": online(),
		"u3": offline(),
		"u4": {}, // hidden
	}}
	svc := getgroupmembersonline.NewService(pres)

	got, err := svc.Execute(context.Background(), "u1", []string{"u2", "u3", "u4"})
	require.NoError(t, err)
	assert.Equal(t, 1, got.OnlineCount)
	assert.Equal(t, "u1", pres.viewer)
	assert.Equal(t, []string{"u2", "u3", "u4"}, pres.targets)
}

func TestExecute_EmptyTargets_ZeroCount(t *testing.T) {
	pres := &stubPresence{}
	svc := getgroupmembersonline.NewService(pres)

	got, err := svc.Execute(context.Background(), "u1", nil)
	require.NoError(t, err)
	assert.Equal(t, 0, got.OnlineCount)
	assert.Empty(t, pres.targets)
}

func TestExecute_ResolveManyError_Propagates(t *testing.T) {
	boom := errors.New("presence down")
	svc := getgroupmembersonline.NewService(&stubPresence{err: boom})

	_, err := svc.Execute(context.Background(), "u1", []string{"u2"})
	assert.ErrorIs(t, err, boom)
}
