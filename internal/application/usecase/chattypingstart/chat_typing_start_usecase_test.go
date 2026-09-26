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
	domainresponse "socket-gateway-service/internal/domain/response"
	"socket-gateway-service/internal/domain/routing"
)

type routeCall struct {
	userID  string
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
func (d *stubDispatcher) RouteToUsers(context.Context, []string, any) error {
	return nil
}
func (d *stubDispatcher) RouteToDevice(context.Context, string, string, any) error {
	return nil
}
func (d *stubDispatcher) Route(context.Context, routing.OutboundMessage) (routing.DeliveryOutcome, error) {
	return routing.DeliveryOutcome{}, nil
}

const (
	testSocketID = "sock-1"
	testUserID   = "user-1"
	testReceiver = "018f1234-5678-7890-abcd-ef1234567891"
	testChatID   = "cccccccccccccccccccc"
)

func validReq() Request {
	return Request{
		ChatID:     testChatID,
		ChatType:   chat.ChatTypeDirect,
		ReceiverID: testReceiver,
	}
}

func newHarness(t *testing.T) (*Service, socketsession.SocketSessionStore, *stubDispatcher) {
	t.Helper()
	sessions := socketsession.NewSocketSessionStore()
	dispatch := &stubDispatcher{}
	return NewService(dispatch, sessions), sessions, dispatch
}

func withSession(s socketsession.SocketSessionStore) {
	s.Set(testSocketID, socketsession.UserSessionData{
		UserID: testUserID, DeviceID: "device-1", Role: socketsession.RoleUserMobile,
		Platform: socketsession.PlatformAndroid,
	})
}

func TestTypingStart_InvalidRequestIsSilentNoop(t *testing.T) {
	svc, sessions, dispatch := newHarness(t)
	withSession(sessions)

	err := svc.Handle(context.Background(), testSocketID, Request{ChatID: "", ChatType: chat.ChatTypeDirect, ReceiverID: testReceiver})
	require.NoError(t, err)
	assert.Empty(t, dispatch.calls)
}

func TestTypingStart_MissingSessionIsNoop(t *testing.T) {
	svc, _, dispatch := newHarness(t)
	err := svc.Handle(context.Background(), testSocketID, validReq())
	require.NoError(t, err)
	assert.Empty(t, dispatch.calls)
}

func TestTypingStart_SuccessRoutesToUser(t *testing.T) {
	svc, sessions, dispatch := newHarness(t)
	withSession(sessions)

	req := validReq()
	req.MessageType = chat.MessageTypeImage
	err := svc.Handle(context.Background(), testSocketID, req)
	require.NoError(t, err)

	require.Len(t, dispatch.calls, 1)
	c := dispatch.calls[0]
	assert.Equal(t, testReceiver, c.userID)

	payload, ok := c.payload.(domainresponse.ResponsePayload[chatevent.ChatTypingStartEvent])
	require.True(t, ok)
	assert.Equal(t, event.ChatTypingStart, payload.Event)
	assert.Equal(t, domainresponse.StatusSuccess, payload.Status)
	assert.Equal(t, testChatID, payload.Data.ChatID)
	assert.Equal(t, testUserID, payload.Data.SenderID)
	assert.Equal(t, chat.MessageTypeImage, payload.Data.MessageType)
}

func TestTypingStart_DefaultsMessageTypeToText(t *testing.T) {
	svc, sessions, dispatch := newHarness(t)
	withSession(sessions)

	// MessageType omitted -> Validate normalises to text.
	err := svc.Handle(context.Background(), testSocketID, validReq())
	require.NoError(t, err)
	require.Len(t, dispatch.calls, 1)
	payload := dispatch.calls[0].payload.(domainresponse.ResponsePayload[chatevent.ChatTypingStartEvent])
	assert.Equal(t, chat.MessageTypeText, payload.Data.MessageType)
}

func TestTypingStart_PropagatesRouteError(t *testing.T) {
	svc, sessions, dispatch := newHarness(t)
	dispatch.err = errors.New("route boom")
	withSession(sessions)

	err := svc.Handle(context.Background(), testSocketID, validReq())
	require.ErrorIs(t, err, dispatch.err)
}
