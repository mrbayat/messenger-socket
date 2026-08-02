package presenceresolver

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"socket-gateway-service/internal/domain/presence"
)

// stubPrivacy is a hand-written privacypolicy.PrivacyPolicyService.
type stubPrivacy struct {
	allowed map[string]bool
	err     error
}

func (p stubPrivacy) CanViewLastSeen(context.Context, string, string) (bool, error) {
	return false, nil
}
func (p stubPrivacy) CanViewLastSeenMany(_ context.Context, _ string, targets []string) (map[string]bool, error) {
	if p.err != nil {
		return nil, p.err
	}
	out := make(map[string]bool, len(targets))
	for _, t := range targets {
		out[t] = p.allowed[t]
	}
	return out, nil
}

// stubPresence is a hand-written userpresence.UserPresenceService.
type stubPresence struct {
	byUser map[string]presence.UserPresence
	err    error
}

func (s stubPresence) GetUserPresence(context.Context, string) (presence.UserPresence, error) {
	return presence.UserPresence{}, nil
}
func (s stubPresence) GetUsersPresenceMany(_ context.Context, ids []string) (map[string]presence.UserPresence, error) {
	if s.err != nil {
		return nil, s.err
	}
	out := make(map[string]presence.UserPresence, len(ids))
	for _, id := range ids {
		out[id] = s.byUser[id]
	}
	return out, nil
}

func TestResolve_EmptyIDs(t *testing.T) {
	svc := NewService(stubPrivacy{}, stubPresence{})
	_, err := svc.Resolve(context.Background(), "", "t")
	assert.ErrorIs(t, err, ErrEmptyUserID)
	_, err = svc.Resolve(context.Background(), "v", "")
	assert.ErrorIs(t, err, ErrEmptyUserID)
}

func TestResolve_AllowedOnline(t *testing.T) {
	priv := stubPrivacy{allowed: map[string]bool{"t": true}}
	pres := stubPresence{byUser: map[string]presence.UserPresence{
		"t": {IsOnline: true, OnlineDevices: 3, LastSeenAt: 555},
	}}
	svc := NewService(priv, pres)

	got, err := svc.Resolve(context.Background(), "v", "t")
	require.NoError(t, err)
	require.NotNil(t, got.Status)
	assert.Equal(t, presence.PresenceStatusOnline, *got.Status)
	assert.Equal(t, int64(555), got.LastSeenAt)
	assert.Equal(t, int64(3), got.OnlineDevices)
}

func TestResolve_AllowedOffline(t *testing.T) {
	priv := stubPrivacy{allowed: map[string]bool{"t": true}}
	pres := stubPresence{byUser: map[string]presence.UserPresence{
		"t": {IsOnline: false, LastSeenAt: 100},
	}}
	svc := NewService(priv, pres)

	got, err := svc.Resolve(context.Background(), "v", "t")
	require.NoError(t, err)
	require.NotNil(t, got.Status)
	assert.Equal(t, presence.PresenceStatusOffline, *got.Status)
	assert.Equal(t, int64(100), got.LastSeenAt)
}

func TestResolve_VisibilityDeniedIsHidden(t *testing.T) {
	priv := stubPrivacy{allowed: map[string]bool{"t": false}}
	pres := stubPresence{byUser: map[string]presence.UserPresence{"t": {IsOnline: true}}}
	svc := NewService(priv, pres)

	got, err := svc.Resolve(context.Background(), "v", "t")
	require.NoError(t, err)
	assert.Nil(t, got.Status, "denied visibility yields the hidden shape")
	assert.Zero(t, got.LastSeenAt)
	assert.Zero(t, got.OnlineDevices)
}

func TestResolve_DownstreamErrorFoldsToHidden(t *testing.T) {
	// Single-user Resolve folds ResolveMany errors into the hidden shape.
	priv := stubPrivacy{err: errors.New("privacy down")}
	svc := NewService(priv, stubPresence{})

	got, err := svc.Resolve(context.Background(), "v", "t")
	require.NoError(t, err, "single Resolve never surfaces downstream errors")
	assert.Nil(t, got.Status)
}

func TestResolveMany_EmptyTargets(t *testing.T) {
	svc := NewService(stubPrivacy{}, stubPresence{})
	got, err := svc.ResolveMany(context.Background(), "v", nil)
	require.NoError(t, err)
	assert.NotNil(t, got)
	assert.Empty(t, got)
}

func TestResolveMany_EmptyViewer(t *testing.T) {
	svc := NewService(stubPrivacy{}, stubPresence{})
	_, err := svc.ResolveMany(context.Background(), "", []string{"t"})
	assert.ErrorIs(t, err, ErrEmptyUserID)
}

func TestResolveMany_EmptyTargetInList(t *testing.T) {
	svc := NewService(stubPrivacy{}, stubPresence{})
	_, err := svc.ResolveMany(context.Background(), "v", []string{"t", ""})
	assert.ErrorIs(t, err, ErrEmptyUserID)
}

func TestResolveMany_PrivacyErrorPropagates(t *testing.T) {
	priv := stubPrivacy{err: errors.New("privacy down")}
	svc := NewService(priv, stubPresence{})
	_, err := svc.ResolveMany(context.Background(), "v", []string{"t"})
	assert.Error(t, err, "batch ResolveMany propagates downstream errors")
}

func TestResolveMany_PresenceErrorPropagates(t *testing.T) {
	pres := stubPresence{err: errors.New("presence down")}
	svc := NewService(stubPrivacy{allowed: map[string]bool{"t": true}}, pres)
	_, err := svc.ResolveMany(context.Background(), "v", []string{"t"})
	assert.Error(t, err)
}

func TestResolveMany_MixedAllowedAndDenied(t *testing.T) {
	priv := stubPrivacy{allowed: map[string]bool{"a": true, "b": false}}
	pres := stubPresence{byUser: map[string]presence.UserPresence{
		"a": {IsOnline: true, OnlineDevices: 1},
		"b": {IsOnline: true, OnlineDevices: 9},
	}}
	svc := NewService(priv, pres)

	got, err := svc.ResolveMany(context.Background(), "v", []string{"a", "b"})
	require.NoError(t, err)

	require.NotNil(t, got["a"].Status)
	assert.Equal(t, presence.PresenceStatusOnline, *got["a"].Status)
	assert.Nil(t, got["b"].Status, "denied target is hidden even though online")
}
