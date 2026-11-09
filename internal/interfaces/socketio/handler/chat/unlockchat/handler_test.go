package unlockchat

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"socket-gateway-service/internal/application/socketsession"
	"socket-gateway-service/internal/domain/chat/unlockchat"
	"socket-gateway-service/internal/domain/event"
	"socket-gateway-service/internal/domain/messagestate"
	domainresponse "socket-gateway-service/internal/domain/response"
	"socket-gateway-service/internal/domain/routing"
)

const (
	testSocketID = "sock-1"
	testUserID   = "01900000-0000-7000-8000-0000000000a1"
	testDeviceID = "device-1"
	testChatID   = "chat-0000000000000000000001"
)

func validArgs() []any {
	return []any{map[string]any{"chatId": testChatID}}
}

func TestUnlockChat_Success_UnlocksAndRouteToUser(t *testing.T) {
	h, dispatch, states, _ := newTestHandler()

	require.NoError(t, h.handle(context.Background(), testSocketID, validArgs()))

	require.Len(t, states.unlockCalls, 1)
	assert.Equal(t, unlockCall{userID: testUserID, chatID: testChatID}, states.unlockCalls[0])

	require.Len(t, dispatch.userCalls, 1)
	assert.Equal(t, testUserID, dispatch.userCalls[0].userID)
	ack, ok := dispatch.userCalls[0].payload.(domainresponse.ResponsePayload[unlockchat.UnlockChatAckPayload])
	require.True(t, ok, "ack type %T", dispatch.userCalls[0].payload)
	assert.Equal(t, event.UnlockChatAck, ack.Event)
	assert.Equal(t, unlockchat.UnlockChatAckPayload{ChatID: testChatID, DeviceID: testDeviceID}, ack.Data)
}

func TestUnlockChat_InvalidPayload_BadRequestNoUnlock(t *testing.T) {
	h, dispatch, states, errs := newTestHandler()

	require.NoError(t, h.handle(context.Background(), testSocketID, []any{map[string]any{"chatId": "short"}}))

	assert.Equal(t, 1, errs.badRequests)
	assert.Empty(t, states.unlockCalls)
	assert.Empty(t, dispatch.userCalls)
}

func TestUnlockChat_UnlockFailure_ReturnsError(t *testing.T) {
	h, dispatch, states, _ := newTestHandler()
	states.err = errors.New("grpc down")

	err := h.handle(context.Background(), testSocketID, validArgs())
	require.Error(t, err)
	assert.Empty(t, dispatch.userCalls)
	assert.Len(t, states.unlockCalls, 1)
}

func TestUnlockChat_RouteFailure_StillSucceeds(t *testing.T) {
	h, dispatch, _, _ := newTestHandler()
	dispatch.userErr = errors.New("route failed")

	require.NoError(t, h.handle(context.Background(), testSocketID, validArgs()))
	require.Len(t, dispatch.userCalls, 1)
}

func TestUnlockChat_NoSession_NoOp(t *testing.T) {
	h, dispatch, states, _ := newTestHandler()
	h.sessions = &stubSessions{m: map[string]socketsession.UserSessionData{}}

	require.NoError(t, h.handle(context.Background(), testSocketID, validArgs()))
	assert.Empty(t, states.unlockCalls)
	assert.Empty(t, dispatch.userCalls)
}

func newTestHandler() (*Handler, *stubDispatcher, *fakeChatStates, *stubErrors) {
	dispatch := &stubDispatcher{}
	states := &fakeChatStates{}
	errs := &stubErrors{}
	sessions := &stubSessions{m: map[string]socketsession.UserSessionData{
		testSocketID: {UserID: testUserID, DeviceID: testDeviceID},
	}}
	h := NewHandler(states, dispatch, errs, sessions)
	return h, dispatch, states, errs
}

type unlockCall struct {
	userID, chatID string
}

type fakeChatStates struct {
	unlockCalls []unlockCall
	err         error
}

func (f *fakeChatStates) GetChatStates(context.Context, string, int64) (messagestate.ChatStatesPage, error) {
	panic("unexpected")
}
func (f *fakeChatStates) GetChatState(context.Context, string, string) (messagestate.ChatState, error) {
	panic("unexpected")
}
func (f *fakeChatStates) DeleteChatState(context.Context, string, string) error { panic("unexpected") }
func (f *fakeChatStates) PinChatMessage(context.Context, string, string, string, string) error {
	panic("unexpected")
}
func (f *fakeChatStates) UnpinChatMessage(context.Context, string, string, string, string) error {
	panic("unexpected")
}
func (f *fakeChatStates) LockChat(context.Context, string, string) error {
	panic("unexpected LockChat")
}
func (f *fakeChatStates) UnlockChat(_ context.Context, userID, chatID string) error {
	f.unlockCalls = append(f.unlockCalls, unlockCall{userID, chatID})
	return f.err
}
func (f *fakeChatStates) SetChatArchived(context.Context, string, string, bool) error {
	panic("unexpected SetChatArchived")
}
func (f *fakeChatStates) SetChatPinned(context.Context, string, string, bool) error {
	panic("unexpected SetChatPinned")
}

type stubDispatcher struct {
	mu        sync.Mutex
	userCalls []userCall
	userErr   error
}

type userCall struct {
	userID  string
	payload any
}

func (d *stubDispatcher) EmitLocal(context.Context, string, any) error { return nil }
func (d *stubDispatcher) RouteToUser(_ context.Context, userID string, payload any) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.userCalls = append(d.userCalls, userCall{userID, payload})
	return d.userErr
}
func (d *stubDispatcher) RouteToUsers(context.Context, []string, any) error { return nil }
func (d *stubDispatcher) Route(context.Context, routing.OutboundMessage) (routing.DeliveryOutcome, error) {
	return routing.DeliveryOutcome{}, nil
}
func (d *stubDispatcher) RouteToDevice(context.Context, string, string, any) error { return nil }

type stubSessions struct {
	m map[string]socketsession.UserSessionData
}

func (s *stubSessions) Get(id string) (socketsession.UserSessionData, bool) {
	v, ok := s.m[id]
	return v, ok
}
func (s *stubSessions) Set(string, socketsession.UserSessionData)    {}
func (s *stubSessions) Delete(string)                                {}
func (s *stubSessions) UpdateTokenExpireTime(string, time.Time) bool { return false }
func (s *stubSessions) SetActive(string, bool) (changed, found bool) { return false, false }

type stubErrors struct{ badRequests int }

func (e *stubErrors) EmitBadRequest(context.Context, string) error {
	e.badRequests++
	return nil
}
func (e *stubErrors) EmitInternalError(context.Context, string) error { return nil }
func (e *stubErrors) EmitNotFound(context.Context, string) error      { return nil }
func (e *stubErrors) EmitAccessDenied(context.Context, string) error  { return nil }
func (e *stubErrors) EmitAccessTokenExpired(context.Context, string) error {
	return nil
}
