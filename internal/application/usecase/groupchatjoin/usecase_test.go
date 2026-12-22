package groupchatjoin_test

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"socket-gateway-service/internal/application/port"
	presencesubscribersvc "socket-gateway-service/internal/application/service/presencesubscriber"
	"socket-gateway-service/internal/application/socketsession"
	"socket-gateway-service/internal/application/usecase/getgroupmembersonline"
	"socket-gateway-service/internal/application/usecase/groupchatjoin"
	"socket-gateway-service/internal/domain/account"
	"socket-gateway-service/internal/domain/event"
	"socket-gateway-service/internal/domain/group"
	"socket-gateway-service/internal/domain/groupmessaging"
	domainresponse "socket-gateway-service/internal/domain/response"
	"socket-gateway-service/internal/domain/routing"
)

type stubSessions struct {
	data socketsession.UserSessionData
	ok   bool
}

func (s *stubSessions) Set(string, socketsession.UserSessionData) {}
func (s *stubSessions) Get(string) (socketsession.UserSessionData, bool) {
	return s.data, s.ok
}
func (s *stubSessions) Delete(string)                                {}
func (s *stubSessions) UpdateTokenExpireTime(string, time.Time) bool { return false }
func (s *stubSessions) SetActive(string, bool) (bool, bool)          { return false, false }

type stubDispatch struct {
	emits     []any
	socketIDs []string
	emitErr   error
}

func (d *stubDispatch) EmitLocal(_ context.Context, socketID string, payload any) error {
	if d.emitErr != nil {
		return d.emitErr
	}
	d.emits = append(d.emits, payload)
	d.socketIDs = append(d.socketIDs, socketID)
	return nil
}

// requireGroupNotFound asserts that exactly one frame was emitted, to
// socketID, and that it is group:notfound {groupId} with status success.
func requireGroupNotFound(t *testing.T, d *stubDispatch, socketID, groupID string) {
	t.Helper()
	require.Len(t, d.emits, 1)
	assert.Equal(t, []string{socketID}, d.socketIDs)
	frame, ok := d.emits[0].(domainresponse.ResponsePayload[groupmessaging.GroupRef])
	require.True(t, ok, "emitted frame is %T", d.emits[0])
	assert.Equal(t, event.GroupNotFound, frame.Event)
	assert.Equal(t, domainresponse.StatusSuccess, frame.Status)
	assert.Equal(t, groupmessaging.GroupRef{GroupID: groupID}, frame.Data)

	raw, err := json.Marshal(frame)
	require.NoError(t, err)
	assert.JSONEq(t,
		`{"event":"group:notfound","status":"success","data":{"groupId":"`+groupID+`"}}`,
		string(raw))
}
func (d *stubDispatch) RouteToUser(context.Context, string, any) error    { return nil }
func (d *stubDispatch) RouteToUsers(context.Context, []string, any) error { return nil }
func (d *stubDispatch) RouteToDevice(context.Context, string, string, any) error {
	return nil
}
func (d *stubDispatch) Route(context.Context, routing.OutboundMessage) (routing.DeliveryOutcome, error) {
	return routing.DeliveryOutcome{}, nil
}

type stubErrors struct {
	badRequest    bool
	internalError bool
}

func (e *stubErrors) EmitBadRequest(context.Context, string) error {
	e.badRequest = true
	return nil
}
func (e *stubErrors) EmitInternalError(context.Context, string) error {
	e.internalError = true
	return nil
}
func (e *stubErrors) EmitNotFound(context.Context, string) error           { return nil }
func (e *stubErrors) EmitAccessDenied(context.Context, string) error       { return nil }
func (e *stubErrors) EmitAccessTokenExpired(context.Context, string) error { return nil }

type stubAsync struct {
	runInline bool
	runCount  int
}

func (a *stubAsync) Run(fn func(ctx context.Context)) {
	a.runCount++
	if a.runInline {
		fn(context.Background())
	}
}

type stubPresence struct {
	groupID string
	userID  string
	calls   int
	err     error
}

func (p *stubPresence) Subscribe(context.Context, string, string, string) error { return nil }
func (p *stubPresence) SubscribeGroup(_ context.Context, groupID, userID string) error {
	p.calls++
	p.groupID = groupID
	p.userID = userID
	return p.err
}
func (p *stubPresence) Unsubscribe(context.Context, string, string) error      { return nil }
func (p *stubPresence) UnsubscribeGroup(context.Context, string, string) error { return nil }
func (p *stubPresence) GroupSubscribers(context.Context, []string) (map[string][]string, error) {
	return nil, nil
}
func (p *stubPresence) Subscribers(context.Context, string) ([]presencesubscribersvc.Subscriber, error) {
	return nil, nil
}

type stubGroups struct {
	roster  []string
	err     error
	groupID string
	calls   int
}

func (g *stubGroups) GetGroupMemberIDs(_ context.Context, groupID, _ string) ([]string, error) {
	g.calls++
	g.groupID = groupID
	if g.err != nil {
		return nil, g.err
	}
	return append([]string(nil), g.roster...), nil
}
func (g *stubGroups) ListUserGroups(context.Context, string) ([]group.UserGroup, error) {
	return nil, errors.New("unused")
}
func (g *stubGroups) GetUserGroupsVersion(context.Context, string) (string, error) {
	return "-", nil
}

func (g *stubGroups) ListUserActiveGroups(context.Context, string) ([]string, error) {
	return nil, errors.New("unused")
}

type stubAccounts struct {
	closed bool
	err    error
	userID string
	calls  int
}

func (a *stubAccounts) GetUserPrivacySettings(context.Context, string) (account.UserPrivacySettings, error) {
	return account.UserPrivacySettings{}, errors.New("unused")
}
func (a *stubAccounts) GetUserNotificationSettings(context.Context, string) (account.UserNotificationSettings, error) {
	return account.UserNotificationSettings{}, errors.New("unused")
}
func (a *stubAccounts) ReadReceiptsEnabledForBoth(context.Context, string, string) (bool, error) {
	return false, errors.New("unused")
}
func (a *stubAccounts) PushNotificationsDisabled(context.Context, string) (bool, error) {
	return false, errors.New("unused")
}
func (a *stubAccounts) LastSeenVisibilityClosed(_ context.Context, userID string) (bool, error) {
	a.calls++
	a.userID = userID
	return a.closed, a.err
}
func (a *stubAccounts) GetUsersPrivacySettingsMany(context.Context, []string) (map[string]account.UserPrivacySettings, error) {
	return nil, errors.New("unused")
}

type stubMembersOnline struct {
	result  getgroupmembersonline.Result
	err     error
	userID  string
	targets []string
	calls   int
}

func (m *stubMembersOnline) Execute(_ context.Context, userID string, targets []string) (getgroupmembersonline.Result, error) {
	m.calls++
	m.userID = userID
	m.targets = append([]string(nil), targets...)
	return m.result, m.err
}

func newService(
	groups *stubGroups,
	accounts *stubAccounts,
	members *stubMembersOnline,
	presence *stubPresence,
	dispatch *stubDispatch,
	async *stubAsync,
	errs *stubErrors,
	sessions *stubSessions,
) *groupchatjoin.Service {
	if groups == nil {
		groups = &stubGroups{}
	}
	if accounts == nil {
		accounts = &stubAccounts{}
	}
	if members == nil {
		members = &stubMembersOnline{}
	}
	if presence == nil {
		presence = &stubPresence{}
	}
	if dispatch == nil {
		dispatch = &stubDispatch{}
	}
	if async == nil {
		async = &stubAsync{}
	}
	if errs == nil {
		errs = &stubErrors{}
	}
	if sessions == nil {
		sessions = &stubSessions{}
	}
	return groupchatjoin.NewService(groups, accounts, members, presence, dispatch, async, errs, sessions)
}

func TestHandle_MissingSession_SilentNoop(t *testing.T) {
	err := newService(nil, nil, nil, nil, nil, nil, nil, nil).Handle(
		context.Background(), "s1",
		groupmessaging.GroupChatJoinPayload{GroupID: "018f0000-0000-7000-8000-000000000001"},
	)
	require.NoError(t, err)
}

func TestHandle_InvalidGroupID_BadRequest(t *testing.T) {
	errs := &stubErrors{}
	err := newService(&stubGroups{roster: []string{"u1"}}, nil, nil, nil, nil, nil, errs, &stubSessions{
		ok:   true,
		data: socketsession.UserSessionData{UserID: "u1", DeviceID: "d1"},
	}).Handle(context.Background(), "s1", groupmessaging.GroupChatJoinPayload{GroupID: "not-uuid"})
	require.NoError(t, err)
	assert.True(t, errs.badRequest)
}

func TestHandle_NotMember_EmitsGroupNotFound(t *testing.T) {
	const gid = "018f0000-0000-7000-8000-000000000001"
	dispatch := &stubDispatch{}
	presence := &stubPresence{}
	async := &stubAsync{runInline: true}
	members := &stubMembersOnline{result: getgroupmembersonline.Result{OnlineCount: 3}}
	groups := &stubGroups{roster: []string{"u2", "u3"}}
	accounts := &stubAccounts{}

	err := newService(groups, accounts, members, presence, dispatch, async, nil, &stubSessions{
		ok:   true,
		data: socketsession.UserSessionData{UserID: "u1", DeviceID: "d1"},
	}).Handle(context.Background(), "sock", groupmessaging.GroupChatJoinPayload{GroupID: gid})
	require.NoError(t, err)

	assert.Equal(t, 1, groups.calls)
	assert.Equal(t, 1, accounts.calls)
	assert.Equal(t, gid, groups.groupID)
	requireGroupNotFound(t, dispatch, "sock", gid)
	assert.Equal(t, 0, async.runCount)
	assert.Equal(t, 0, presence.calls)
	assert.Equal(t, 0, members.calls)
}

func TestHandle_RosterMiss_EmitsGroupNotFound(t *testing.T) {
	const gid = "018f0000-0000-7000-8000-000000000001"
	// Both soft misses of the roster lookup: unknown group and a group
	// GMS has no state for.
	for name, rosterErr := range map[string]error{
		"not found":           port.ErrGRPCNotFound,
		"failed precondition": port.ErrGRPCFailedPrecondition,
	} {
		t.Run(name, func(t *testing.T) {
			dispatch := &stubDispatch{}
			accounts := &stubAccounts{}
			async := &stubAsync{runInline: true}
			errs := &stubErrors{}
			err := newService(&stubGroups{err: rosterErr}, accounts, nil, nil, dispatch, async, errs, &stubSessions{
				ok:   true,
				data: socketsession.UserSessionData{UserID: "u1", DeviceID: "d1"},
			}).Handle(context.Background(), "sock", groupmessaging.GroupChatJoinPayload{GroupID: gid})
			require.NoError(t, err)
			assert.Equal(t, 1, accounts.calls)
			requireGroupNotFound(t, dispatch, "sock", gid)
			assert.Equal(t, 0, async.runCount)
			assert.False(t, errs.internalError)
		})
	}
}

// Unknown group and non-member must be indistinguishable to the caller.
func TestHandle_UnknownGroupAndNonMember_SameFrame(t *testing.T) {
	const gid = "018f0000-0000-7000-8000-000000000001"
	session := &stubSessions{ok: true, data: socketsession.UserSessionData{UserID: "u1", DeviceID: "d1"}}
	payload := groupmessaging.GroupChatJoinPayload{GroupID: gid}

	unknown := &stubDispatch{}
	require.NoError(t, newService(&stubGroups{err: port.ErrGRPCNotFound}, nil, nil, nil, unknown, nil, nil, session).
		Handle(context.Background(), "sock", payload))
	nonMember := &stubDispatch{}
	require.NoError(t, newService(&stubGroups{roster: []string{"u2"}}, nil, nil, nil, nonMember, nil, nil, session).
		Handle(context.Background(), "sock", payload))

	assert.Equal(t, unknown.emits, nonMember.emits)
	assert.Equal(t, unknown.socketIDs, nonMember.socketIDs)
}

func TestHandle_NotMember_EmitFailureIsNotSurfaced(t *testing.T) {
	const gid = "018f0000-0000-7000-8000-000000000001"
	dispatch := &stubDispatch{emitErr: errors.New("socket gone")}
	errs := &stubErrors{}
	async := &stubAsync{runInline: true}
	err := newService(&stubGroups{roster: []string{"u2"}}, nil, nil, nil, dispatch, async, errs, &stubSessions{
		ok:   true,
		data: socketsession.UserSessionData{UserID: "u1", DeviceID: "d1"},
	}).Handle(context.Background(), "sock", groupmessaging.GroupChatJoinPayload{GroupID: gid})
	require.NoError(t, err)
	assert.False(t, errs.internalError)
	assert.Equal(t, 0, async.runCount)
}

func TestHandle_RosterError_InternalError(t *testing.T) {
	const gid = "018f0000-0000-7000-8000-000000000001"
	errs := &stubErrors{}
	err := newService(&stubGroups{err: errors.New("redis")}, nil, nil, nil, nil, nil, errs, &stubSessions{
		ok:   true,
		data: socketsession.UserSessionData{UserID: "u1", DeviceID: "d1"},
	}).Handle(context.Background(), "sock", groupmessaging.GroupChatJoinPayload{GroupID: gid})
	require.NoError(t, err)
	assert.True(t, errs.internalError)
}

func TestHandle_LastSeenPrivacyError_InternalError(t *testing.T) {
	const gid = "018f0000-0000-7000-8000-000000000001"
	errs := &stubErrors{}
	err := newService(&stubGroups{roster: []string{"u1"}}, &stubAccounts{err: errors.New("privacy down")}, nil, nil, nil, nil, errs, &stubSessions{
		ok:   true,
		data: socketsession.UserSessionData{UserID: "u1", DeviceID: "d1"},
	}).Handle(context.Background(), "sock", groupmessaging.GroupChatJoinPayload{GroupID: gid})
	require.NoError(t, err)
	assert.True(t, errs.internalError)
}

func TestHandle_LastSeenClosed_SkipsPresence(t *testing.T) {
	const gid = "018f0000-0000-7000-8000-000000000001"
	dispatch := &stubDispatch{}
	presence := &stubPresence{}
	async := &stubAsync{runInline: true}
	members := &stubMembersOnline{result: getgroupmembersonline.Result{OnlineCount: 7}}
	accounts := &stubAccounts{closed: true}

	err := newService(&stubGroups{roster: []string{"u1", "u2"}}, accounts, members, presence, dispatch, async, nil, &stubSessions{
		ok:   true,
		data: socketsession.UserSessionData{UserID: "u1", DeviceID: "d1"},
	}).Handle(context.Background(), "sock", groupmessaging.GroupChatJoinPayload{GroupID: gid})
	require.NoError(t, err)

	assert.Equal(t, 1, accounts.calls)
	assert.Equal(t, "u1", accounts.userID)
	assert.Equal(t, 0, async.runCount)
	assert.Equal(t, 0, presence.calls)
	assert.Equal(t, 0, members.calls)
	assert.Empty(t, dispatch.emits)
}

func TestHandle_Valid_SubscribeAndMembersOnline(t *testing.T) {
	const gid = "018f0000-0000-7000-8000-000000000001"
	dispatch := &stubDispatch{}
	presence := &stubPresence{}
	async := &stubAsync{runInline: true}
	members := &stubMembersOnline{result: getgroupmembersonline.Result{OnlineCount: 7}}
	accounts := &stubAccounts{closed: false}

	err := newService(&stubGroups{roster: []string{"u1", "u2", "u3"}}, accounts, members, presence, dispatch, async, nil, &stubSessions{
		ok:   true,
		data: socketsession.UserSessionData{UserID: "u1", DeviceID: "d1"},
	}).Handle(context.Background(), "sock", groupmessaging.GroupChatJoinPayload{GroupID: gid})
	require.NoError(t, err)

	assert.Equal(t, 1, accounts.calls)
	require.Len(t, dispatch.emits, 1)
	online, ok := dispatch.emits[0].(domainresponse.ResponsePayload[groupmessaging.MembersOnlineData])
	require.True(t, ok)
	assert.Equal(t, event.GroupMembersOnline, online.Event)
	assert.Equal(t, gid, online.Data.GroupID)
	assert.Equal(t, 7, online.Data.OnlineCount)

	assert.Equal(t, 1, async.runCount)
	assert.Equal(t, 1, presence.calls)
	assert.Equal(t, gid, presence.groupID)
	assert.Equal(t, "u1", presence.userID)
	assert.Equal(t, 1, members.calls)
	assert.Equal(t, "u1", members.userID)
	assert.Equal(t, []string{"u2", "u3"}, members.targets)
}

func TestHandle_ZeroOnlineCount_SkipsEmit(t *testing.T) {
	const gid = "018f0000-0000-7000-8000-000000000001"
	dispatch := &stubDispatch{}
	presence := &stubPresence{}
	async := &stubAsync{runInline: true}
	members := &stubMembersOnline{result: getgroupmembersonline.Result{OnlineCount: 0}}

	err := newService(&stubGroups{roster: []string{"u1", "u2"}}, &stubAccounts{}, members, presence, dispatch, async, nil, &stubSessions{
		ok:   true,
		data: socketsession.UserSessionData{UserID: "u1", DeviceID: "d1"},
	}).Handle(context.Background(), "sock", groupmessaging.GroupChatJoinPayload{GroupID: gid})
	require.NoError(t, err)

	assert.Equal(t, 1, presence.calls)
	assert.Equal(t, 1, members.calls)
	assert.Empty(t, dispatch.emits)
}

func TestHandle_MembersOnlineError_StillSubscribes(t *testing.T) {
	const gid = "018f0000-0000-7000-8000-000000000001"
	dispatch := &stubDispatch{}
	presence := &stubPresence{}
	async := &stubAsync{runInline: true}
	members := &stubMembersOnline{err: errors.New("resolver down")}

	err := newService(&stubGroups{roster: []string{"u1", "u2"}}, &stubAccounts{}, members, presence, dispatch, async, nil, &stubSessions{
		ok:   true,
		data: socketsession.UserSessionData{UserID: "u1", DeviceID: "d1"},
	}).Handle(context.Background(), "sock", groupmessaging.GroupChatJoinPayload{GroupID: gid})
	require.NoError(t, err)

	assert.Empty(t, dispatch.emits)
	assert.Equal(t, 1, presence.calls)
	assert.Equal(t, 1, members.calls)
	assert.Equal(t, []string{"u2"}, members.targets)
}
