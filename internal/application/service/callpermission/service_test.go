package callpermission_test

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"socket-gateway-service/internal/application/service/callpermission"
	"socket-gateway-service/internal/domain/account"
	"socket-gateway-service/internal/domain/call"
	"socket-gateway-service/internal/domain/contact"
)

const (
	caller = "caller"
	callee = "callee"
)

type stubAccount struct {
	settings account.UserPrivacySettings
	err      error
	gotUser  string
}

func (s *stubAccount) GetUserPrivacySettings(_ context.Context, userID string) (account.UserPrivacySettings, error) {
	s.gotUser = userID
	return s.settings, s.err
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
func (s *stubAccount) GetUsersPrivacySettingsMany(context.Context, []string) (map[string]account.UserPrivacySettings, error) {
	return nil, errors.New("callpermission must use GetUserPrivacySettings")
}

type stubBlock struct {
	blocked    bool
	err        error
	gotBlocker string
	gotBlocked string
}

func (s *stubBlock) ListBlockedUsers(context.Context, string) (map[string]struct{}, error) {
	return map[string]struct{}{}, nil
}
func (s *stubBlock) IsBlocked(_ context.Context, blockerID, blockedID string) (bool, error) {
	s.gotBlocker, s.gotBlocked = blockerID, blockedID
	return s.blocked, s.err
}
func (s *stubBlock) IsEitherBlocked(context.Context, string, string) (bool, error) {
	return false, errors.New("callpermission must use IsBlocked (one direction)")
}
func (s *stubBlock) IsEitherBlockedMany(context.Context, string, []string) (map[string]bool, error) {
	return nil, errors.New("unexpected IsEitherBlockedMany")
}
func (s *stubBlock) IsBlockedByMany(context.Context, string, []string) (map[string]bool, error) {
	return nil, errors.New("unexpected IsBlockedByMany")
}

type stubContact struct {
	has      bool
	err      error
	calls    int
	gotOwner string
	gotTgt   string
	gotType  contact.ContactType
}

func (s *stubContact) GetContacts(context.Context, string, contact.ContactType) (map[string]struct{}, error) {
	return nil, errors.New("unexpected GetContacts")
}
func (s *stubContact) HasContact(_ context.Context, owner, target string, ct contact.ContactType) (bool, error) {
	s.calls++
	s.gotOwner, s.gotTgt, s.gotType = owner, target, ct
	return s.has, s.err
}
func (s *stubContact) IsViewerInTargetsContacts(context.Context, string, []string, contact.ContactType) (map[string]bool, error) {
	return nil, errors.New("unexpected IsViewerInTargetsContacts")
}

type fixture struct {
	acc *stubAccount
	blk *stubBlock
	con *stubContact
	svc *callpermission.Service
}

func newFixture(visibility account.Visibility) *fixture {
	f := &fixture{
		acc: &stubAccount{settings: account.UserPrivacySettings{CallsVisibility: visibility}},
		blk: &stubBlock{},
		con: &stubContact{},
	}
	f.svc = callpermission.NewService(f.acc, f.blk, f.con)
	return f
}

func TestCanCall_EmptyIDs(t *testing.T) {
	f := newFixture(account.VisibilityEveryone)

	got, err := f.svc.CanCall(context.Background(), "", callee)
	require.ErrorIs(t, err, callpermission.ErrEmptyUserID)
	assert.Equal(t, call.CallPermissionDenied, got)

	got, err = f.svc.CanCall(context.Background(), caller, "")
	require.ErrorIs(t, err, callpermission.ErrEmptyUserID)
	assert.Equal(t, call.CallPermissionDenied, got)
}

func TestCanCall_Everyone_Allowed(t *testing.T) {
	f := newFixture(account.VisibilityEveryone)

	got, err := f.svc.CanCall(context.Background(), caller, callee)
	require.NoError(t, err)
	assert.Equal(t, call.CallPermissionAllowed, got)
	assert.Equal(t, callee, f.acc.gotUser, "the callee's settings decide")
	assert.Zero(t, f.con.calls, "no contact lookup for everyone")
}

func TestCanCall_EmptyVisibility_DefaultsToEveryone(t *testing.T) {
	f := newFixture("")

	got, err := f.svc.CanCall(context.Background(), caller, callee)
	require.NoError(t, err)
	assert.Equal(t, call.CallPermissionAllowed, got)
}

func TestCanCall_Nobody_Denied(t *testing.T) {
	f := newFixture(account.VisibilityNobody)

	got, err := f.svc.CanCall(context.Background(), caller, callee)
	require.NoError(t, err)
	assert.Equal(t, call.CallPermissionDenied, got)
	assert.Zero(t, f.con.calls)
}

func TestCanCall_UnknownVisibility_Denied(t *testing.T) {
	f := newFixture(account.Visibility("custom"))

	got, err := f.svc.CanCall(context.Background(), caller, callee)
	require.NoError(t, err)
	assert.Equal(t, call.CallPermissionDenied, got)
}

func TestCanCall_Contacts_CallerInCalleeContacts_Allowed(t *testing.T) {
	f := newFixture(account.VisibilityContacts)
	f.con.has = true

	got, err := f.svc.CanCall(context.Background(), caller, callee)
	require.NoError(t, err)
	assert.Equal(t, call.CallPermissionAllowed, got)
	assert.Equal(t, callee, f.con.gotOwner, "callee owns the contact list")
	assert.Equal(t, caller, f.con.gotTgt)
	assert.Equal(t, contact.ContactTypeOutgoing, f.con.gotType, "one direction: callee's own contacts only")
}

func TestCanCall_Contacts_CallerNotInCalleeContacts_Denied(t *testing.T) {
	f := newFixture(account.VisibilityContacts)

	got, err := f.svc.CanCall(context.Background(), caller, callee)
	require.NoError(t, err)
	assert.Equal(t, call.CallPermissionDenied, got)
}

func TestCanCall_Blocked_WinsOverEveryone(t *testing.T) {
	f := newFixture(account.VisibilityEveryone)
	f.blk.blocked = true

	got, err := f.svc.CanCall(context.Background(), caller, callee)
	require.NoError(t, err)
	assert.Equal(t, call.CallPermissionBlocked, got)
	assert.Equal(t, callee, f.blk.gotBlocker, "direction: callee is the blocker")
	assert.Equal(t, caller, f.blk.gotBlocked)
}

func TestCanCall_Blocked_SkipsContactLookup(t *testing.T) {
	f := newFixture(account.VisibilityContacts)
	f.blk.blocked = true
	f.con.has = true

	got, err := f.svc.CanCall(context.Background(), caller, callee)
	require.NoError(t, err)
	assert.Equal(t, call.CallPermissionBlocked, got)
	assert.Zero(t, f.con.calls)
}

func TestCanCall_DownstreamErrors_FailClosed(t *testing.T) {
	boom := errors.New("boom")

	t.Run("block", func(t *testing.T) {
		f := newFixture(account.VisibilityEveryone)
		f.blk.err = boom
		got, err := f.svc.CanCall(context.Background(), caller, callee)
		require.ErrorIs(t, err, boom)
		assert.Equal(t, call.CallPermissionDenied, got)
	})
	t.Run("account", func(t *testing.T) {
		f := newFixture(account.VisibilityEveryone)
		f.acc.err = boom
		got, err := f.svc.CanCall(context.Background(), caller, callee)
		require.ErrorIs(t, err, boom)
		assert.Equal(t, call.CallPermissionDenied, got)
	})
	t.Run("contact", func(t *testing.T) {
		f := newFixture(account.VisibilityContacts)
		f.con.err = boom
		got, err := f.svc.CanCall(context.Background(), caller, callee)
		require.ErrorIs(t, err, boom)
		assert.Equal(t, call.CallPermissionDenied, got)
	})
}
