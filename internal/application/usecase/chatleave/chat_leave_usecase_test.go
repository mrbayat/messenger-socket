package chatleave

import (
	"context"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	presencesubscribersvc "socket-gateway-service/internal/application/service/presencesubscriber"
	"socket-gateway-service/internal/application/socketsession"
	"socket-gateway-service/internal/domain/chat"
)

// ---------------------------------------------------------------------------
// Hand-written fakes.
// ---------------------------------------------------------------------------

type stubAsync struct {
	mu        sync.Mutex
	runCount  int
	runInline bool
}

func (a *stubAsync) Run(fn func(ctx context.Context)) {
	a.mu.Lock()
	a.runCount++
	inline := a.runInline
	a.mu.Unlock()
	if inline {
		fn(context.Background())
	}
}

func (a *stubAsync) count() int {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.runCount
}

type unsubscribeCall struct {
	watchedUserID, subscriberDeviceID string
}

type stubPresence struct {
	mu               sync.Mutex
	unsubscribeCalls []unsubscribeCall
}

func (p *stubPresence) Subscribe(context.Context, string, string, string) error { return nil }
func (p *stubPresence) SubscribeGroup(context.Context, string, string) error   { return nil }
func (p *stubPresence) UnsubscribeGroup(context.Context, string, string) error { return nil }
func (p *stubPresence) GroupSubscribers(context.Context, []string) (map[string][]string, error) {
	return nil, nil
}
func (p *stubPresence) Unsubscribe(_ context.Context, watchedUserID, subscriberDeviceID string) error {
	p.mu.Lock()
	p.unsubscribeCalls = append(p.unsubscribeCalls, unsubscribeCall{watchedUserID, subscriberDeviceID})
	p.mu.Unlock()
	return nil
}
func (p *stubPresence) Subscribers(context.Context, string) ([]presencesubscribersvc.Subscriber, error) {
	return nil, nil
}

const (
	testSocketID = "sock-1"
	testUserID   = "user-1"
	testDeviceID = "device-1"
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

type harness struct {
	svc      *Service
	sessions socketsession.SocketSessionStore
	async    *stubAsync
	presence *stubPresence
}

func newHarness(t *testing.T) *harness {
	t.Helper()
	sessions := socketsession.NewSocketSessionStore()
	async := &stubAsync{}
	presence := &stubPresence{}
	svc := NewService(presence, async, sessions)
	return &harness{svc, sessions, async, presence}
}

func (h *harness) withSession() {
	h.sessions.Set(testSocketID, socketsession.UserSessionData{
		UserID: testUserID, DeviceID: testDeviceID, Role: socketsession.RoleUserMobile,
		Platform: socketsession.PlatformAndroid,
	})
}

// ---------------------------------------------------------------------------
// Tests.
// ---------------------------------------------------------------------------

func TestChatLeave_InvalidRequestReturnsError(t *testing.T) {
	h := newHarness(t)
	h.withSession()

	err := h.svc.Handle(context.Background(), testSocketID, Request{ChatID: ""})
	require.Error(t, err)
	assert.ErrorContains(t, err, "chatId: required")
	assert.Equal(t, 0, h.async.count(), "no teardown scheduled on invalid input")
}

func TestChatLeave_MissingSessionIsNoop(t *testing.T) {
	h := newHarness(t)

	err := h.svc.Handle(context.Background(), testSocketID, validReq())
	require.NoError(t, err)
	assert.Equal(t, 0, h.async.count())
}

func TestChatLeave_SuccessSchedulesUnsubscribe(t *testing.T) {
	h := newHarness(t)
	h.async.runInline = true
	h.withSession()

	err := h.svc.Handle(context.Background(), testSocketID, validReq())
	require.NoError(t, err)
	assert.Equal(t, 1, h.async.count())

	require.Len(t, h.presence.unsubscribeCalls, 1)
	c := h.presence.unsubscribeCalls[0]
	assert.Equal(t, testReceiver, c.watchedUserID)
	assert.Equal(t, testDeviceID, c.subscriberDeviceID)
}

func TestChatLeave_MissingReceiverFailsValidation(t *testing.T) {
	h := newHarness(t)
	h.async.runInline = true
	h.withSession()

	req := validReq()
	req.ReceiverID = ""

	err := h.svc.Handle(context.Background(), testSocketID, req)
	require.Error(t, err)
	assert.ErrorContains(t, err, "receiverId: required")
	assert.Equal(t, 0, h.async.count())
}
