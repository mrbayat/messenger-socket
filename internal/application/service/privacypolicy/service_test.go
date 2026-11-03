package privacypolicy_test

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"socket-gateway-service/internal/application/service/privacypolicy"
	"socket-gateway-service/internal/domain/account"
	"socket-gateway-service/internal/domain/contact"
)

type stubAccount struct {
	manyFn func(ctx context.Context, userIDs []string) (map[string]account.UserPrivacySettings, error)
}

func (s *stubAccount) GetUserPrivacySettings(context.Context, string) (account.UserPrivacySettings, error) {
	return account.UserPrivacySettings{}, nil
}
func (s *stubAccount) GetUserNotificationSettings(context.Context, string) (account.UserNotificationSettings, error) {
	return account.UserNotificationSettings{}, nil
}
func (s *stubAccount) ReadReceiptsEnabledForBoth(context.Context, string, string) (bool, error) {
	return false, nil
}
func (s *stubAccount) PushNotificationsDisabled(context.Context, string) (bool, error) {
	return false, nil
}
func (s *stubAccount) LastSeenVisibilityClosed(context.Context, string) (bool, error) {
	return false, nil
}
func (s *stubAccount) GetUsersPrivacySettingsMany(ctx context.Context, userIDs []string) (map[string]account.UserPrivacySettings, error) {
	if s.manyFn != nil {
		return s.manyFn(ctx, userIDs)
	}
	return map[string]account.UserPrivacySettings{}, nil
}

type stubBlock struct {
	manyFn func(ctx context.Context, viewer string, targets []string) (map[string]bool, error)
}

func (s *stubBlock) ListBlockedUsers(context.Context, string) (map[string]struct{}, error) {
	return map[string]struct{}{}, nil
}
func (s *stubBlock) IsBlocked(context.Context, string, string) (bool, error) { return false, nil }
func (s *stubBlock) IsEitherBlocked(context.Context, string, string) (bool, error) {
	return false, nil
}
func (s *stubBlock) IsEitherBlockedMany(context.Context, string, []string) (map[string]bool, error) {
	return nil, errors.New("privacypolicy must use IsBlockedByMany, not IsEitherBlockedMany")
}
func (s *stubBlock) IsBlockedByMany(ctx context.Context, viewer string, targets []string) (map[string]bool, error) {
	if s.manyFn != nil {
		return s.manyFn(ctx, viewer, targets)
	}
	out := make(map[string]bool, len(targets))
	for _, t := range targets {
		out[t] = false
	}
	return out, nil
}

type stubContact struct {
	inTargetsFn func(ctx context.Context, viewer string, targets []string, ct contact.ContactType) (map[string]bool, error)
	called      bool
}

func (s *stubContact) GetContacts(context.Context, string, contact.ContactType) (map[string]struct{}, error) {
	return map[string]struct{}{}, nil
}
func (s *stubContact) HasContact(context.Context, string, string, contact.ContactType) (bool, error) {
	return false, nil
}
func (s *stubContact) IsViewerInTargetsContacts(ctx context.Context, viewer string, targets []string, ct contact.ContactType) (map[string]bool, error) {
	s.called = true
	if s.inTargetsFn != nil {
		return s.inTargetsFn(ctx, viewer, targets, ct)
	}
	out := make(map[string]bool, len(targets))
	for _, t := range targets {
		out[t] = false
	}
	return out, nil
}

func TestCanViewLastSeen_EmptyIDs_ReturnsErr(t *testing.T) {
	svc := privacypolicy.NewService(&stubAccount{}, &stubBlock{}, &stubContact{})
	_, err := svc.CanViewLastSeen(context.Background(), "", "t")
	assert.ErrorIs(t, err, privacypolicy.ErrEmptyUserID)
	_, err = svc.CanViewLastSeen(context.Background(), "v", "")
	assert.ErrorIs(t, err, privacypolicy.ErrEmptyUserID)
}

func TestCanViewLastSeenMany_EmptyViewer_ReturnsErr(t *testing.T) {
	svc := privacypolicy.NewService(&stubAccount{}, &stubBlock{}, &stubContact{})
	_, err := svc.CanViewLastSeenMany(context.Background(), "", []string{"t"})
	assert.ErrorIs(t, err, privacypolicy.ErrEmptyUserID)
}

func TestCanViewLastSeenMany_EmptyTargets_NoIO(t *testing.T) {
	acct := &stubAccount{manyFn: func(context.Context, []string) (map[string]account.UserPrivacySettings, error) {
		t.Fatal("should not fetch privacy")
		return nil, nil
	}}
	svc := privacypolicy.NewService(acct, &stubBlock{}, &stubContact{})
	got, err := svc.CanViewLastSeenMany(context.Background(), "viewer", nil)
	require.NoError(t, err)
	require.NotNil(t, got)
	assert.Empty(t, got)
}

func TestCanViewLastSeenMany_SelfAlwaysAllowed(t *testing.T) {
	svc := privacypolicy.NewService(&stubAccount{}, &stubBlock{}, &stubContact{})
	got, err := svc.CanViewLastSeenMany(context.Background(), "me", []string{"me"})
	require.NoError(t, err)
	assert.True(t, got["me"])
}

func TestCanViewLastSeenMany_EveryoneAllows(t *testing.T) {
	acct := &stubAccount{manyFn: func(_ context.Context, ids []string) (map[string]account.UserPrivacySettings, error) {
		out := make(map[string]account.UserPrivacySettings, len(ids))
		for _, id := range ids {
			out[id] = account.UserPrivacySettings{LastSeenVisibility: account.VisibilityEveryone}
		}
		return out, nil
	}}
	contactSvc := &stubContact{}
	svc := privacypolicy.NewService(acct, &stubBlock{}, contactSvc)

	got, err := svc.CanViewLastSeen(context.Background(), "viewer", "target")
	require.NoError(t, err)
	assert.True(t, got)
	assert.False(t, contactSvc.called)
}

func TestCanViewLastSeenMany_TargetNobody_Denies(t *testing.T) {
	acct := &stubAccount{manyFn: func(_ context.Context, ids []string) (map[string]account.UserPrivacySettings, error) {
		return map[string]account.UserPrivacySettings{
			"viewer": {LastSeenVisibility: account.VisibilityEveryone},
			"target": {LastSeenVisibility: account.VisibilityNobody},
		}, nil
	}}
	svc := privacypolicy.NewService(acct, &stubBlock{}, &stubContact{})
	got, err := svc.CanViewLastSeen(context.Background(), "viewer", "target")
	require.NoError(t, err)
	assert.False(t, got)
}

func TestCanViewLastSeenMany_ViewerPrivacyNotConsulted(t *testing.T) {
	acct := &stubAccount{manyFn: func(_ context.Context, ids []string) (map[string]account.UserPrivacySettings, error) {
		assert.Equal(t, []string{"t1", "t2"}, ids, "viewer's privacy must not be fetched")
		out := map[string]account.UserPrivacySettings{}
		for _, id := range ids {
			out[id] = account.UserPrivacySettings{LastSeenVisibility: account.VisibilityEveryone}
		}
		return out, nil
	}}
	svc := privacypolicy.NewService(acct, &stubBlock{}, &stubContact{})
	got, err := svc.CanViewLastSeenMany(context.Background(), "viewer", []string{"t1", "t2"})
	require.NoError(t, err)
	assert.True(t, got["t1"])
	assert.True(t, got["t2"])
}

func TestCanViewLastSeenMany_Blocked_Denies(t *testing.T) {
	acct := &stubAccount{manyFn: func(_ context.Context, ids []string) (map[string]account.UserPrivacySettings, error) {
		out := make(map[string]account.UserPrivacySettings, len(ids))
		for _, id := range ids {
			out[id] = account.UserPrivacySettings{LastSeenVisibility: account.VisibilityEveryone}
		}
		return out, nil
	}}
	blockSvc := &stubBlock{manyFn: func(_ context.Context, _ string, targets []string) (map[string]bool, error) {
		return map[string]bool{targets[0]: true}, nil
	}}
	svc := privacypolicy.NewService(acct, blockSvc, &stubContact{})
	got, err := svc.CanViewLastSeen(context.Background(), "viewer", "target")
	require.NoError(t, err)
	assert.False(t, got)
}

func TestCanViewLastSeenMany_ContactsGate_UsesContactCheck(t *testing.T) {
	acct := &stubAccount{manyFn: func(_ context.Context, ids []string) (map[string]account.UserPrivacySettings, error) {
		return map[string]account.UserPrivacySettings{
			"viewer": {LastSeenVisibility: account.VisibilityEveryone},
			"target": {LastSeenVisibility: account.VisibilityContacts},
		}, nil
	}}
	contactSvc := &stubContact{inTargetsFn: func(_ context.Context, viewer string, targets []string, ct contact.ContactType) (map[string]bool, error) {
		assert.Equal(t, "viewer", viewer)
		assert.Equal(t, []string{"target"}, targets)
		assert.Equal(t, contact.ContactTypeOutgoing, ct, "only target's outgoing contacts grant visibility")
		return map[string]bool{"target": true}, nil
	}}
	svc := privacypolicy.NewService(acct, &stubBlock{}, contactSvc)

	got, err := svc.CanViewLastSeen(context.Background(), "viewer", "target")
	require.NoError(t, err)
	assert.True(t, got)
	assert.True(t, contactSvc.called)
}

func TestCanViewLastSeenMany_UnknownVisibility_Denies(t *testing.T) {
	acct := &stubAccount{manyFn: func(_ context.Context, ids []string) (map[string]account.UserPrivacySettings, error) {
		return map[string]account.UserPrivacySettings{
			"viewer": {LastSeenVisibility: account.VisibilityEveryone},
			"target": {LastSeenVisibility: account.Visibility("custom")},
		}, nil
	}}
	svc := privacypolicy.NewService(acct, &stubBlock{}, &stubContact{})
	got, err := svc.CanViewLastSeen(context.Background(), "viewer", "target")
	require.NoError(t, err)
	assert.False(t, got)
}

func TestCanViewLastSeenMany_DownstreamError_Propagates(t *testing.T) {
	boom := errors.New("account boom")
	acct := &stubAccount{manyFn: func(context.Context, []string) (map[string]account.UserPrivacySettings, error) {
		return nil, boom
	}}
	svc := privacypolicy.NewService(acct, &stubBlock{}, &stubContact{})
	_, err := svc.CanViewLastSeenMany(context.Background(), "viewer", []string{"t"})
	assert.ErrorIs(t, err, boom)
}

func TestCanViewLastSeenMany_SkipsEmptyTargetIDs(t *testing.T) {
	acct := &stubAccount{manyFn: func(_ context.Context, ids []string) (map[string]account.UserPrivacySettings, error) {
		assert.Equal(t, []string{"t1"}, ids)
		out := make(map[string]account.UserPrivacySettings, len(ids))
		for _, id := range ids {
			out[id] = account.UserPrivacySettings{LastSeenVisibility: account.VisibilityEveryone}
		}
		return out, nil
	}}
	svc := privacypolicy.NewService(acct, &stubBlock{}, &stubContact{})
	got, err := svc.CanViewLastSeenMany(context.Background(), "viewer", []string{"", "t1"})
	require.NoError(t, err)
	_, hasEmpty := got[""]
	assert.False(t, hasEmpty)
	assert.True(t, got["t1"])
}
