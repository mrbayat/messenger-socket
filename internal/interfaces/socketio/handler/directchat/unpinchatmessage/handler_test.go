package unpinchatmessage

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"socket-gateway-service/internal/application/socketsession"
	"socket-gateway-service/internal/domain/chat/directmessage"
	"socket-gateway-service/internal/domain/event"
	"socket-gateway-service/internal/domain/messagestate"
	domainresponse "socket-gateway-service/internal/domain/response"
	"socket-gateway-service/internal/domain/routing"
)

const (
	testSocketID   = "sock-1"
	testUserID     = "01900000-0000-7000-8000-0000000000a1"
	testDeviceID   = "device-1"
	testReceiverID = "01900000-0000-7000-8000-0000000000b1"
	testChatID     = "chat-0000000000000000000001"
	testMsgID      = "01900000-0000-7000-8000-000000000002"
)

func validArgs() []any {
	return []any{map[string]any{
		"chatId":         testChatID,
		"messageId":      testMsgID,
		"receiverUserId": testReceiverID,
	}}
}

func TestUnpinChatMessage_Success_UnpinsAcksAndFansOut(t *testing.T) {
	h, dispatch, states, _ := newTestHandler()

	require.NoError(t, h.handle(context.Background(), testSocketID, validArgs()))

	require.Len(t, states.unpinCalls, 1)
	assert.Equal(t, unpinCall{
		chatID: testChatID, messageID: testMsgID,
		senderUserID: testUserID, receiverUserID: testReceiverID,
	}, states.unpinCalls[0])

	require.Len(t, dispatch.local, 1)
	ack, ok := dispatch.local[0].payload.(domainresponse.ResponsePayload[directmessage.UnpinChatMessageAckPayload])
	require.True(t, ok, "ack type %T", dispatch.local[0].payload)
	assert.Equal(t, event.UnpinChatMessageAck, ack.Event)
	assert.Equal(t, directmessage.UnpinChatMessageAckPayload{ChatID: testChatID, MessageID: testMsgID}, ack.Data)

	require.Len(t, dispatch.usersCalls, 1)
	assert.Equal(t, []string{testUserID, testReceiverID}, dispatch.usersCalls[0].userIDs)
	fanout, ok := dispatch.usersCalls[0].payload.(domainresponse.ResponsePayload[directmessage.UnpinChatMessageEvent])
	require.True(t, ok, "fanout type %T", dispatch.usersCalls[0].payload)
	assert.Equal(t, event.UnpinChatMessage, fanout.Event)
	assert.Equal(t, directmessage.UnpinChatMessageEvent{
		ChatID: testChatID, MessageID: testMsgID, DeviceID: testDeviceID,
	}, fanout.Data)
}

func TestUnpinChatMessage_EmptyReceiver_FansOutOnlyToActor(t *testing.T) {
	h, dispatch, states, _ := newTestHandler()

	require.NoError(t, h.handle(context.Background(), testSocketID, []any{map[string]any{
		"chatId":    testChatID,
		"messageId": testMsgID,
	}}))

	require.Len(t, states.unpinCalls, 1)
	assert.Empty(t, states.unpinCalls[0].receiverUserID)
	require.Len(t, dispatch.usersCalls, 1)
	assert.Equal(t, []string{testUserID}, dispatch.usersCalls[0].userIDs)
}

func TestUnpinChatMessage_InvalidPayload_BadRequestNoUnpin(t *testing.T) {
	h, dispatch, states, errs := newTestHandler()

	require.NoError(t, h.handle(context.Background(), testSocketID, []any{map[string]any{
		"chatId": "short", "messageId": "bad", "receiverUserId": "also-bad",
	}}))

	assert.Equal(t, 1, errs.badRequests)
	assert.Empty(t, states.unpinCalls)
	assert.Empty(t, dispatch.local)
	assert.Empty(t, dispatch.usersCalls)
}

func TestUnpinChatMessage_UnpinFailure_ReturnsError(t *testing.T) {
	h, dispatch, states, _ := newTestHandler()
	states.err = errors.New("grpc down")

	err := h.handle(context.Background(), testSocketID, validArgs())
	require.Error(t, err)
	assert.Empty(t, dispatch.local)
	assert.Empty(t, dispatch.usersCalls)
	assert.Len(t, states.unpinCalls, 1)
}

func TestUnpinChatMessage_FanoutFailure_StillSucceeds(t *testing.T) {
	h, dispatch, _, _ := newTestHandler()
	dispatch.usersErr = errors.New("route failed")

	require.NoError(t, h.handle(context.Background(), testSocketID, validArgs()))
	require.Len(t, dispatch.local, 1)
	require.Len(t, dispatch.usersCalls, 1)
}

func TestUnpinChatMessage_NoSession_NoOp(t *testing.T) {
	h, dispatch, states, _ := newTestHandler()
	h.sessions = &stubSessions{m: map[string]socketsession.UserSessionData{}}

	require.NoError(t, h.handle(context.Background(), testSocketID, validArgs()))
	assert.Empty(t, states.unpinCalls)
	assert.Empty(t, dispatch.local)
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

type unpinCall struct {
	chatID, messageID, senderUserID, receiverUserID string
}

type fakeChatStates struct {
	unpinCalls []unpinCall
	err        error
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
func (f *fakeChatStates) UnpinChatMessage(_ context.Context, chatID, messageID, senderUserID, receiverUserID string) error {
	f.unpinCalls = append(f.unpinCalls, unpinCall{chatID, messageID, senderUserID, receiverUserID})
	return f.err
}

func (f *fakeChatStates) LockChat(context.Context, string, string) error {
	panic("unexpected LockChat")
}

func (f *fakeChatStates) UnlockChat(context.Context, string, string) error {
	panic("unexpected UnlockChat")
}
func (f *fakeChatStates) SetChatArchived(context.Context, string, string, bool) error {
	panic("unexpected SetChatArchived")
}
func (f *fakeChatStates) SetChatPinned(context.Context, string, string, bool) error {
	panic("unexpected SetChatPinned")
}


type stubDispatcher struct {
	mu         sync.Mutex
	local      []localCall
	usersCalls []usersCall
	usersErr   error
}

type localCall struct {
	socketID string
	payload  any
}

type usersCall struct {
	userIDs []string
	payload any
}

func (d *stubDispatcher) EmitLocal(_ context.Context, socketID string, payload any) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.local = append(d.local, localCall{socketID, payload})
	return nil
}
func (d *stubDispatcher) RouteToUser(context.Context, string, any) error { return nil }
func (d *stubDispatcher) RouteToUsers(_ context.Context, userIDs []string, payload any) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	copied := append([]string(nil), userIDs...)
	d.usersCalls = append(d.usersCalls, usersCall{copied, payload})
	return d.usersErr
}
func (d *stubDispatcher) RouteToDevice(context.Context, string, string, any) error { return nil }
func (d *stubDispatcher) Route(context.Context, routing.OutboundMessage) (routing.DeliveryOutcome, error) {
	return routing.DeliveryOutcome{}, nil
}

type stubSessions struct {
	m map[string]socketsession.UserSessionData
}

func (s *stubSessions) Get(id string) (socketsession.UserSessionData, bool) {
	v, ok := s.m[id]
	return v, ok
}
func (s *stubSessions) Set(string, socketsession.UserSessionData)     {}
func (s *stubSessions) Delete(string)                                {}
func (s *stubSessions) UpdateTokenExpireTime(string, time.Time) bool { return false }
func (s *stubSessions) SetActive(string, bool) (changed, found bool) { return false, false }

type stubErrors struct{ badRequests int }

func (e *stubErrors) EmitBadRequest(context.Context, string) error {
	e.badRequests++
	return nil
}
func (e *stubErrors) EmitInternalError(context.Context, string) error      { return nil }
func (e *stubErrors) EmitNotFound(context.Context, string) error           { return nil }
func (e *stubErrors) EmitAccessDenied(context.Context, string) error       { return nil }
func (e *stubErrors) EmitAccessTokenExpired(context.Context, string) error { return nil }
