package chattypingstart

import (
	"context"
	"errors"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"socket-gateway-service/internal/application/socketsession"
	"socket-gateway-service/internal/domain/chat"
	"socket-gateway-service/internal/domain/chat/chatevent"
	"socket-gateway-service/internal/domain/event"
	"socket-gateway-service/internal/domain/group"
	domainresponse "socket-gateway-service/internal/domain/response"
	"socket-gateway-service/internal/domain/routing"
)

type routeCall struct {
	userID  string
	userIDs []string
	payload any
}

type stubDispatcher struct {
	mu    sync.Mutex
	calls []routeCall
	err   error
}

func (d *stubDispatcher) EmitLocal(context.Context, string, any) error { return nil }
func (d *stubDispatcher) RouteToUser(_ context.Context, userID string, payload any) error {
	d.mu.Lock()
	d.calls = append(d.calls, routeCall{userID: userID, payload: payload})
	d.mu.Unlock()
	return d.err
}
func (d *stubDispatcher) RouteToUsers(_ context.Context, userIDs []string, payload any) error {
	d.mu.Lock()
	d.calls = append(d.calls, routeCall{userIDs: append([]string(nil), userIDs...), payload: payload})
	d.mu.Unlock()
	return d.err
}
func (d *stubDispatcher) RouteToDevice(context.Context, string, string, any) error {
	return nil
}
func (d *stubDispatcher) Route(context.Context, routing.OutboundMessage) (routing.DeliveryOutcome, error) {
	return routing.DeliveryOutcome{}, nil
}

type stubGroups struct {
	ids           []string
	err           error
	lastGroupID   string
	lastExcludeID string
	calls         int
}

func (g *stubGroups) GetGroupMemberIDs(_ context.Context, groupID, excludeUserID string) ([]string, error) {
	g.calls++
	g.lastGroupID = groupID
	g.lastExcludeID = excludeUserID
	if g.err != nil {
		return nil, g.err
	}
	out := make([]string, 0, len(g.ids))
	for _, id := range g.ids {
		if excludeUserID != "" && id == excludeUserID {
			continue
		}
		out = append(out, id)
	}
	return out, nil
}

func (g *stubGroups) ListUserGroups(context.Context, string) ([]group.UserGroup, error) {
	return []group.UserGroup{}, nil
}
func (g *stubGroups) GetUserGroupsVersion(context.Context, string) (string, error) {
	return "-", nil
}

func (g *stubGroups) ListUserActiveGroups(context.Context, string) ([]string, error) {
	return []string{}, nil
}

const (
	testSocketID = "sock-1"
	testUserID   = "user-1"
	testReceiver = "018f1234-5678-7890-abcd-ef1234567891"
	testChatID   = "cccccccccccccccccccc"
	testGroupID  = "018f1234-5678-7890-abcd-ef1234567890"
)

func validReq() Request {
	return Request{
		ChatID:     testChatID,
		ChatType:   chat.ChatTypeDirect,
		ReceiverID: testReceiver,
	}
}

func newHarness(t *testing.T) (*Service, socketsession.SocketSessionStore, *stubDispatcher, *stubGroups) {
	t.Helper()
	sessions := socketsession.NewSocketSessionStore()
	dispatch := &stubDispatcher{}
	groups := &stubGroups{}
	return NewService(dispatch, sessions, groups), sessions, dispatch, groups
}

func withSession(s socketsession.SocketSessionStore) {
	s.Set(testSocketID, socketsession.UserSessionData{
		UserID: testUserID, DeviceID: "device-1", Role: socketsession.RoleUserMobile,
		Platform: socketsession.PlatformAndroid,
	})
}

func TestTypingStart_InvalidRequestIsSilentNoop(t *testing.T) {
	svc, sessions, dispatch, _ := newHarness(t)
	withSession(sessions)

	err := svc.Handle(context.Background(), testSocketID, Request{ChatID: "", ChatType: chat.ChatTypeDirect, ReceiverID: testReceiver})
	require.NoError(t, err)
	assert.Empty(t, dispatch.calls)
}

func TestTypingStart_MissingSessionIsNoop(t *testing.T) {
	svc, _, dispatch, _ := newHarness(t)
	err := svc.Handle(context.Background(), testSocketID, validReq())
	require.NoError(t, err)
	assert.Empty(t, dispatch.calls)
}

func TestTypingStart_SuccessRoutesToUser(t *testing.T) {
	svc, sessions, dispatch, groups := newHarness(t)
	withSession(sessions)

	req := validReq()
	req.MessageType = chat.MessageTypeImage
	err := svc.Handle(context.Background(), testSocketID, req)
	require.NoError(t, err)

	require.Len(t, dispatch.calls, 1)
	c := dispatch.calls[0]
	assert.Equal(t, testReceiver, c.userID)
	assert.Empty(t, c.userIDs)
	assert.Equal(t, 0, groups.calls)

	payload, ok := c.payload.(domainresponse.ResponsePayload[chatevent.ChatTypingStartEvent])
	require.True(t, ok)
	assert.Equal(t, event.ChatTypingStart, payload.Event)
	assert.Equal(t, domainresponse.StatusSuccess, payload.Status)
	assert.Equal(t, testChatID, payload.Data.ChatID)
	assert.Equal(t, testUserID, payload.Data.SenderID)
	assert.Equal(t, chat.ChatTypeDirect, payload.Data.ChatType)
	assert.Equal(t, chat.MessageTypeImage, payload.Data.MessageType)
}

func TestTypingStart_GroupRoutesToMembersExcludingSender(t *testing.T) {
	svc, sessions, dispatch, groups := newHarness(t)
	withSession(sessions)
	groups.ids = []string{testUserID, "u2", "u3"}

	req := Request{
		ChatID:   testGroupID,
		ChatType: chat.ChatTypeGroup,
	}
	err := svc.Handle(context.Background(), testSocketID, req)
	require.NoError(t, err)

	require.Equal(t, 1, groups.calls)
	assert.Equal(t, testGroupID, groups.lastGroupID)
	assert.Equal(t, testUserID, groups.lastExcludeID)

	require.Len(t, dispatch.calls, 1)
	c := dispatch.calls[0]
	assert.Empty(t, c.userID)
	assert.Equal(t, []string{"u2", "u3"}, c.userIDs)

	payload := c.payload.(domainresponse.ResponsePayload[chatevent.ChatTypingStartEvent])
	assert.Equal(t, chat.ChatTypeGroup, payload.Data.ChatType)
	assert.Equal(t, testGroupID, payload.Data.ChatID)
	assert.Equal(t, testUserID, payload.Data.SenderID)
}

func TestTypingStart_GroupEmptyRosterIsNoop(t *testing.T) {
	svc, sessions, dispatch, groups := newHarness(t)
	withSession(sessions)
	groups.ids = []string{testUserID} // only sender → excluded → empty

	err := svc.Handle(context.Background(), testSocketID, Request{
		ChatID: testGroupID, ChatType: chat.ChatTypeGroup,
	})
	require.NoError(t, err)
	assert.Empty(t, dispatch.calls)
}

func TestTypingStart_GroupMemberLookupErrorPropagates(t *testing.T) {
	svc, sessions, dispatch, groups := newHarness(t)
	withSession(sessions)
	groups.err = errors.New("members boom")

	err := svc.Handle(context.Background(), testSocketID, Request{
		ChatID: testGroupID, ChatType: chat.ChatTypeGroup,
	})
	require.ErrorIs(t, err, groups.err)
	assert.Empty(t, dispatch.calls)
}

func TestTypingStart_DefaultsMessageTypeToText(t *testing.T) {
	svc, sessions, dispatch, _ := newHarness(t)
	withSession(sessions)

	// MessageType omitted -> Validate normalises to text.
	err := svc.Handle(context.Background(), testSocketID, validReq())
	require.NoError(t, err)
	require.Len(t, dispatch.calls, 1)
	payload := dispatch.calls[0].payload.(domainresponse.ResponsePayload[chatevent.ChatTypingStartEvent])
	assert.Equal(t, chat.MessageTypeText, payload.Data.MessageType)
}

func TestTypingStart_PropagatesRouteError(t *testing.T) {
	svc, sessions, dispatch, _ := newHarness(t)
	dispatch.err = errors.New("route boom")
	withSession(sessions)

	err := svc.Handle(context.Background(), testSocketID, validReq())
	require.ErrorIs(t, err, dispatch.err)
}
