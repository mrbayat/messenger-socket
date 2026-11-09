package archivechatsync

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"socket-gateway-service/internal/application/socketsession"
	"socket-gateway-service/internal/domain/chat/archivechat"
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

func validArgs(archived bool) []any {
	return []any{map[string]any{
		"chatId":   testChatID,
		"archived": archived,
	}}
}

func TestArchiveChatSync_Success_SetsAndFansOut(t *testing.T) {
	h, dispatch, states, _ := newTestHandler()

	require.NoError(t, h.handle(context.Background(), testSocketID, validArgs(true)))

	require.Len(t, states.archiveCalls, 1)
	assert.Equal(t, archiveCall{
		userID: testUserID, chatID: testChatID, archived: true,
	}, states.archiveCalls[0])

	assert.Zero(t, dispatch.localCalls)
	require.Len(t, dispatch.userCalls, 1)
	assert.Equal(t, testUserID, dispatch.userCalls[0].userID)
	fanout, ok := dispatch.userCalls[0].payload.(domainresponse.ResponsePayload[archivechat.ArchiveChatSyncEvent])
	require.True(t, ok, "fanout type %T", dispatch.userCalls[0].payload)
	assert.Equal(t, event.ArchiveChatSync, fanout.Event)
	assert.Equal(t, archivechat.ArchiveChatSyncEvent{
		ChatID: testChatID, Archived: true, DeviceID: testDeviceID,
	}, fanout.Data)
}

func TestArchiveChatSync_Unarchive_PassesFalse(t *testing.T) {
	h, _, states, _ := newTestHandler()

	require.NoError(t, h.handle(context.Background(), testSocketID, validArgs(false)))

	require.Len(t, states.archiveCalls, 1)
	assert.False(t, states.archiveCalls[0].archived)
}

func TestArchiveChatSync_InvalidPayload_BadRequestNoSet(t *testing.T) {
	h, dispatch, states, errs := newTestHandler()

	require.NoError(t, h.handle(context.Background(), testSocketID, []any{map[string]any{
		"chatId": "short", "archived": true,
	}}))

	assert.Equal(t, 1, errs.badRequests)
	assert.Empty(t, states.archiveCalls)
	assert.Zero(t, dispatch.localCalls)
	assert.Empty(t, dispatch.userCalls)
}

func TestArchiveChatSync_SetFailure_ReturnsError(t *testing.T) {
	h, dispatch, states, _ := newTestHandler()
	states.err = errors.New("grpc down")

	err := h.handle(context.Background(), testSocketID, validArgs(true))
	require.Error(t, err)
	assert.Zero(t, dispatch.localCalls)
	assert.Empty(t, dispatch.userCalls)
	assert.Len(t, states.archiveCalls, 1)
}

func TestArchiveChatSync_FanoutFailure_StillSucceeds(t *testing.T) {
	h, dispatch, _, _ := newTestHandler()
	dispatch.userErr = errors.New("route failed")

	require.NoError(t, h.handle(context.Background(), testSocketID, validArgs(true)))
	assert.Zero(t, dispatch.localCalls)
	require.Len(t, dispatch.userCalls, 1)
}

func TestArchiveChatSync_NoSession_NoOp(t *testing.T) {
	h, dispatch, states, _ := newTestHandler()
	h.sessions = &stubSessions{m: map[string]socketsession.UserSessionData{}}

	require.NoError(t, h.handle(context.Background(), testSocketID, validArgs(true)))
	assert.Empty(t, states.archiveCalls)
	assert.Zero(t, dispatch.localCalls)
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

type archiveCall struct {
	userID, chatID string
	archived       bool
}

type fakeChatStates struct {
	archiveCalls []archiveCall
	err          error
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
func (f *fakeChatStates) LockChat(context.Context, string, string) error   { panic("unexpected") }
func (f *fakeChatStates) UnlockChat(context.Context, string, string) error { panic("unexpected") }
func (f *fakeChatStates) SetChatPinned(context.Context, string, string, bool) error {
	panic("unexpected")
}
func (f *fakeChatStates) SetChatArchived(_ context.Context, userID, chatID string, archived bool) error {
	f.archiveCalls = append(f.archiveCalls, archiveCall{userID, chatID, archived})
	return f.err
}

type stubDispatcher struct {
	localCalls int
	userCalls  []userCall
	userErr    error
}

type userCall struct {
	userID  string
	payload any
}

func (d *stubDispatcher) EmitLocal(context.Context, string, any) error {
	d.localCalls++
	return nil
}
func (d *stubDispatcher) RouteToUser(_ context.Context, userID string, payload any) error {
	d.userCalls = append(d.userCalls, userCall{userID, payload})
	return d.userErr
}
func (d *stubDispatcher) RouteToUsers(context.Context, []string, any) error { return nil }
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
