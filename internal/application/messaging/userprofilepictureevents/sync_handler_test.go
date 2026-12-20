package userprofilepictureevents_test

import (
	"context"
	"encoding/json"
	"errors"
	"sort"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"socket-gateway-service/internal/application/messaging/userprofilepictureevents"
	"socket-gateway-service/internal/domain/account"
	"socket-gateway-service/internal/domain/contact"
	"socket-gateway-service/internal/domain/routing"
)

// stubAccount serves exactly the privacy read SyncHandler performs;
// every other UserAccountService method is unused by this use-case.
type stubAccount struct {
	visibility account.Visibility
	err        error
}

func (s *stubAccount) GetUserPrivacySettings(context.Context, string) (account.UserPrivacySettings, error) {
	if s.err != nil {
		return account.UserPrivacySettings{}, s.err
	}
	return account.UserPrivacySettings{ProfilePhotoVisibility: s.visibility}, nil
}

func (s *stubAccount) GetUserNotificationSettings(context.Context, string) (account.UserNotificationSettings, error) {
	return account.UserNotificationSettings{}, errors.New("not implemented")
}

func (s *stubAccount) ReadReceiptsEnabledForBoth(context.Context, string, string) (bool, error) {
	return false, errors.New("not implemented")
}

func (s *stubAccount) PushNotificationsDisabled(context.Context, string) (bool, error) {
	return false, errors.New("not implemented")
}

func (s *stubAccount) LastSeenVisibilityClosed(context.Context, string) (bool, error) {
	return false, errors.New("not implemented")
}

func (s *stubAccount) GetUsersPrivacySettingsMany(context.Context, []string) (map[string]account.UserPrivacySettings, error) {
	return nil, errors.New("not implemented")
}

// stubContacts records the contact-type the fan-out asked for.
type stubContacts struct {
	contacts     map[string]struct{}
	err          error
	gotType      contact.ContactType
	calledGetFor []string
}

func (s *stubContacts) GetContacts(_ context.Context, userID string, contactType contact.ContactType) (map[string]struct{}, error) {
	s.calledGetFor = append(s.calledGetFor, userID)
	s.gotType = contactType
	if s.err != nil {
		return nil, s.err
	}
	return s.contacts, nil
}

func (s *stubContacts) HasContact(context.Context, string, string, contact.ContactType) (bool, error) {
	return false, errors.New("not implemented")
}

func (s *stubContacts) IsViewerInTargetsContacts(context.Context, string, []string, contact.ContactType) (map[string]bool, error) {
	return nil, errors.New("not implemented")
}

// stubDispatch records both fan-out legs. SyncHandler runs them
// concurrently, so recording is mutex-guarded.
type stubDispatch struct {
	mu         sync.Mutex
	toUser     []string
	toUsers    [][]string
	payloads   []any
	errToUser  error
	errToUsers error
}

func (s *stubDispatch) RouteToUser(_ context.Context, userID string, payload any) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.toUser = append(s.toUser, userID)
	s.payloads = append(s.payloads, payload)
	return s.errToUser
}

func (s *stubDispatch) RouteToUsers(_ context.Context, userIDs []string, payload any) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	ids := append([]string(nil), userIDs...)
	sort.Strings(ids)
	s.toUsers = append(s.toUsers, ids)
	s.payloads = append(s.payloads, payload)
	return s.errToUsers
}

func (s *stubDispatch) RouteToDevice(context.Context, string, string, any) error { return nil }
func (s *stubDispatch) EmitLocal(context.Context, string, any) error             { return nil }
func (s *stubDispatch) Route(context.Context, routing.OutboundMessage) (routing.DeliveryOutcome, error) {
	return routing.DeliveryOutcome{}, nil
}

func pictureEvent() userprofilepictureevents.ProfilePictureEvent {
	return userprofilepictureevents.ProfilePictureEvent{
		EventID: "evt-1",
		UserID:  "user-1",
		FileID:  "file-1",
	}
}

func newSyncHandler(visibility account.Visibility, contacts *stubContacts, dispatch *stubDispatch) *userprofilepictureevents.SyncHandler {
	return userprofilepictureevents.NewSyncHandler(&stubAccount{visibility: visibility}, contacts, dispatch)
}

func assertPicturePayload(t *testing.T, payload any, wantStatus string) {
	t.Helper()
	raw, err := json.Marshal(payload)
	require.NoError(t, err)
	assert.Contains(t, string(raw), `"event":"user:update:profile:picture"`)
	assert.Contains(t, string(raw), `"userId":"user-1"`)
	assert.Contains(t, string(raw), `"profilePicture":"`+wantStatus+`"`)
}

func TestSyncHandler_Uploaded_Everyone_FansOutAllContactsAndOwnDevices(t *testing.T) {
	contacts := &stubContacts{contacts: map[string]struct{}{"c1": {}, "c2": {}, "": {}}}
	dispatch := &stubDispatch{}
	h := newSyncHandler(account.VisibilityEveryone, contacts, dispatch)

	require.NoError(t, h.OnUploaded(context.Background(), pictureEvent()))

	// Part A — all contacts (empty ids filtered), fetched as ContactTypeAll.
	assert.Equal(t, contact.ContactTypeAll, contacts.gotType)
	require.Len(t, dispatch.toUsers, 1)
	assert.Equal(t, []string{"c1", "c2"}, dispatch.toUsers[0])

	// Part B — the owner's own devices always get the frame.
	assert.Equal(t, []string{"user-1"}, dispatch.toUser)

	require.Len(t, dispatch.payloads, 2)
	for _, p := range dispatch.payloads {
		assertPicturePayload(t, p, "updated")
	}
}

func TestSyncHandler_Deleted_Contacts_FansOutOutgoingOnly(t *testing.T) {
	contacts := &stubContacts{contacts: map[string]struct{}{"c1": {}}}
	dispatch := &stubDispatch{}
	h := newSyncHandler(account.VisibilityContacts, contacts, dispatch)

	require.NoError(t, h.OnDeleted(context.Background(), pictureEvent()))

	assert.Equal(t, contact.ContactTypeOutgoing, contacts.gotType)
	require.Len(t, dispatch.toUsers, 1)
	assert.Equal(t, []string{"c1"}, dispatch.toUsers[0])
	assert.Equal(t, []string{"user-1"}, dispatch.toUser)

	require.Len(t, dispatch.payloads, 2)
	for _, p := range dispatch.payloads {
		assertPicturePayload(t, p, "deleted")
	}
}

func TestSyncHandler_Nobody_SkipsContactsButSyncsOwnDevices(t *testing.T) {
	contacts := &stubContacts{}
	dispatch := &stubDispatch{}
	h := newSyncHandler(account.VisibilityNobody, contacts, dispatch)

	require.NoError(t, h.OnUploaded(context.Background(), pictureEvent()))

	// nobody → the contact set is never even fetched.
	assert.Empty(t, contacts.calledGetFor)
	assert.Empty(t, dispatch.toUsers)
	assert.Equal(t, []string{"user-1"}, dispatch.toUser)
}

func TestSyncHandler_NoContacts_NoContactFanOut(t *testing.T) {
	contacts := &stubContacts{contacts: map[string]struct{}{}}
	dispatch := &stubDispatch{}
	h := newSyncHandler(account.VisibilityEveryone, contacts, dispatch)

	require.NoError(t, h.OnUploaded(context.Background(), pictureEvent()))
	assert.Empty(t, dispatch.toUsers)
	assert.Equal(t, []string{"user-1"}, dispatch.toUser)
}

// Fan-out is best-effort: one leg failing must neither abort the other
// nor surface an error (the consumer must commit the offset).
func TestSyncHandler_LegFailures_StillReturnNil(t *testing.T) {
	t.Run("contacts leg fails", func(t *testing.T) {
		contacts := &stubContacts{err: assert.AnError}
		dispatch := &stubDispatch{}
		h := newSyncHandler(account.VisibilityEveryone, contacts, dispatch)

		require.NoError(t, h.OnUploaded(context.Background(), pictureEvent()))
		assert.Equal(t, []string{"user-1"}, dispatch.toUser)
	})

	t.Run("own-devices leg fails", func(t *testing.T) {
		contacts := &stubContacts{contacts: map[string]struct{}{"c1": {}}}
		dispatch := &stubDispatch{errToUser: assert.AnError}
		h := newSyncHandler(account.VisibilityEveryone, contacts, dispatch)

		require.NoError(t, h.OnUploaded(context.Background(), pictureEvent()))
		require.Len(t, dispatch.toUsers, 1)
		assert.Equal(t, []string{"c1"}, dispatch.toUsers[0])
	})

	t.Run("privacy read fails", func(t *testing.T) {
		dispatch := &stubDispatch{}
		h := userprofilepictureevents.NewSyncHandler(&stubAccount{err: assert.AnError}, &stubContacts{}, dispatch)

		require.NoError(t, h.OnUploaded(context.Background(), pictureEvent()))
		assert.Empty(t, dispatch.toUsers)
		assert.Equal(t, []string{"user-1"}, dispatch.toUser)
	})
}
