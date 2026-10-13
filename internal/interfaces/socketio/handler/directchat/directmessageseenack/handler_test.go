package directmessageseenack

import (
	"context"
	"errors"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"socket-gateway-service/internal/application/service/chatstateack"
	"socket-gateway-service/internal/application/service/directmessageseenackvalidator"
	"socket-gateway-service/internal/application/socketsession"
	"socket-gateway-service/internal/domain/chat/directmessage"
	"socket-gateway-service/internal/domain/event"
	"socket-gateway-service/internal/domain/messagestate"
	domainresponse "socket-gateway-service/internal/domain/response"
	"socket-gateway-service/internal/domain/routing"
)

const (
	testSocketID = "sock-1"
	testUserID   = "01900000-0000-7000-8000-0000000000a1"
	testDeviceID = "device-1"
	testSenderID = "01900000-0000-7000-8000-0000000000b1"
	testChatID   = "chat-0000000000000000000001"
	testMsgID    = "01900000-0000-7000-8000-000000000002"
)

func validArgs() []any {
	return []any{map[string]any{
		"chatId":        testChatID,
		"senderId":      testSenderID,
		"lastSeenMsgId": testMsgID,
	}}
}

func TestSeenAck_BuildsCursorAck(t *testing.T) {
	h, _, acks, _ := newTestHandler(true, true)

	require.NoError(t, h.handle(context.Background(), testSocketID, validArgs()))

	require.Len(t, acks.calls, 1)
	assert.Equal(t, chatstateack.Seen, acks.calls[0].kind)
	assert.Equal(t, messagestate.CursorAck{
		UserID:   testUserID,
		DeviceID: testDeviceID,
		PeerID:   testSenderID,
		ChatID:   testChatID,
		MsgID:    testMsgID,
	}, acks.calls[0].ack)
}

func TestSeenAck_Advanced_EchoSeenAndSync(t *testing.T) {
	h, dispatch, _, _ := newTestHandler(true, true)

	require.NoError(t, h.handle(context.Background(), testSocketID, validArgs()))

	assertEcho(t, dispatch)
	require.Len(t, dispatch.routeCalls, 2)

	assert.Equal(t, testSenderID, dispatch.routeCalls[0].userID)
	seen, ok := dispatch.routeCalls[0].payload.(domainresponse.ResponsePayload[directmessage.DirectMessageSeenEvent])
	require.True(t, ok, "seen payload type %T", dispatch.routeCalls[0].payload)
	assert.Equal(t, event.DirectMessageSeen, seen.Event)
	assert.Equal(t, directmessage.DirectMessageSeenEvent{ChatID: testChatID, LastSeenMsgID: testMsgID}, seen.Data)

	assert.Equal(t, testUserID, dispatch.routeCalls[1].userID)
	syncEv, ok := dispatch.routeCalls[1].payload.(domainresponse.ResponsePayload[directmessage.DirectMessageSeenSyncEvent])
	require.True(t, ok, "seen-sync payload type %T", dispatch.routeCalls[1].payload)
	assert.Equal(t, event.DirectMessageSeenSync, syncEv.Event)
	assert.Equal(t, directmessage.DirectMessageSeenSyncEvent{
		ChatID:        testChatID,
		LastSeenMsgID: testMsgID,
		DeviceID:      testDeviceID,
	}, syncEv.Data)
}

func TestSeenAck_PrivacyCheckedWithSenderAndReader(t *testing.T) {
	h, _, _, _ := newTestHandler(true, true)

	require.NoError(t, h.handle(context.Background(), testSocketID, validArgs()))

	privacy := h.privacy.(*fakePrivacy)
	require.Len(t, privacy.calls, 1)
	assert.Equal(t, [2]string{testSenderID, testUserID}, privacy.calls[0], "senderID is the message sender, receiverID is the reader")
}

func TestSeenAck_ReadReceiptsDisabled_NoSeenToSenderButSyncStillSent(t *testing.T) {
	for name, privacy := range map[string]*fakePrivacy{
		"disabled":                  {visible: false},
		"lookup error fails closed": {visible: true, err: errors.New("grpc down")},
	} {
		t.Run(name, func(t *testing.T) {
			h, dispatch, acks, _ := newTestHandler(true, true)
			h.privacy = privacy

			require.NoError(t, h.handle(context.Background(), testSocketID, validArgs()))

			require.Len(t, acks.calls, 1)
			assert.True(t, acks.calls[0].ack.SkipPeer, "peer cursor must not move")
			assertEcho(t, dispatch)
			require.Len(t, dispatch.routeCalls, 1, "only the companion seen-sync")
			assert.Equal(t, testUserID, dispatch.routeCalls[0].userID)
			_, ok := dispatch.routeCalls[0].payload.(domainresponse.ResponsePayload[directmessage.DirectMessageSeenSyncEvent])
			assert.True(t, ok, "remaining route is the seen-sync, got %T", dispatch.routeCalls[0].payload)
		})
	}
}

func TestSeenAck_PrivacyCheckedBeforeRecord(t *testing.T) {
	h, _, acks, _ := newTestHandler(false, true)

	require.NoError(t, h.handle(context.Background(), testSocketID, validArgs()))

	assert.Len(t, h.privacy.(*fakePrivacy).calls, 1)
	assert.Len(t, acks.calls, 1)
}

func TestSeenAck_InvalidPayload_SkipsPrivacyCheck(t *testing.T) {
	h, _, _, _ := newTestHandler(true, true)

	require.NoError(t, h.handle(context.Background(), testSocketID, []any{map[string]any{}}))

	assert.Empty(t, h.privacy.(*fakePrivacy).calls)
}

func TestSeenAck_NotAdvanced_EchoOnly(t *testing.T) {
	h, dispatch, acks, _ := newTestHandler(false, true)

	require.NoError(t, h.handle(context.Background(), testSocketID, validArgs()))

	require.Len(t, acks.calls, 1)
	assertEcho(t, dispatch)
	assert.Empty(t, dispatch.routeCalls)
}

func TestSeenAck_InvalidPayload(t *testing.T) {
	cases := map[string][]any{
		"no args":        nil,
		"undecodable":    {"{not json"},
		"missing sender": {map[string]any{"chatId": testChatID, "lastSeenMsgId": testMsgID}},
		"bad msg id":     {map[string]any{"chatId": testChatID, "senderId": testSenderID, "lastSeenMsgId": "nope"}},
		"short chat id":  {map[string]any{"chatId": "c1", "senderId": testSenderID, "lastSeenMsgId": testMsgID}},
	}
	for name, args := range cases {
		t.Run(name, func(t *testing.T) {
			h, dispatch, acks, errs := newTestHandler(true, true)

			require.NoError(t, h.handle(context.Background(), testSocketID, args))

			assert.Equal(t, 1, errs.badRequest)
			assert.Empty(t, acks.calls)
			assert.Empty(t, dispatch.emitCalls)
			assert.Empty(t, dispatch.routeCalls)
		})
	}
}

func TestSeenAck_NoSession(t *testing.T) {
	h, dispatch, acks, _ := newTestHandler(true, false)

	require.NoError(t, h.handle(context.Background(), testSocketID, validArgs()))

	assert.Empty(t, acks.calls)
	assert.Empty(t, dispatch.routeCalls)
}

func assertEcho(t *testing.T, dispatch *stubDispatcher) {
	t.Helper()
	require.Len(t, dispatch.emitCalls, 1)
	assert.Equal(t, testSocketID, dispatch.emitCalls[0].socketID)
	echo, ok := dispatch.emitCalls[0].payload.(ackEnvelope)
	require.True(t, ok, "echo payload type %T", dispatch.emitCalls[0].payload)
	assert.Equal(t, event.DirectMessageSeenAck, echo.Event)
	assert.Equal(t, directmessage.DirectMessageSeenAckEcho{ChatID: testChatID, LastSeenMsgID: testMsgID}, echo.Data)
}

func newTestHandler(advanced, withSession bool) (*Handler, *stubDispatcher, *fakeRecorder, *stubErrors) {
	sessions := socketsession.NewSocketSessionStore()
	if withSession {
		sessions.Set(testSocketID, socketsession.UserSessionData{UserID: testUserID, DeviceID: testDeviceID})
	}
	dispatch := &stubDispatcher{}
	acks := &fakeRecorder{advanced: advanced}
	errs := &stubErrors{}
	h := NewHandler(directmessageseenackvalidator.NewService(), dispatch, acks, &fakePrivacy{visible: true}, errs, sessions)
	return h, dispatch, acks, errs
}

type fakePrivacy struct {
	visible bool
	err     error
	calls   [][2]string
}

func (p *fakePrivacy) ReadReceiptsEnabledForBoth(_ context.Context, senderID, receiverID string) (bool, error) {
	p.calls = append(p.calls, [2]string{senderID, receiverID})
	return p.visible, p.err
}

type recordCall struct {
	kind chatstateack.Kind
	ack  messagestate.CursorAck
}

type fakeRecorder struct {
	advanced bool
	calls    []recordCall
}

func (r *fakeRecorder) Record(_ context.Context, kind chatstateack.Kind, ack messagestate.CursorAck) bool {
	r.calls = append(r.calls, recordCall{kind: kind, ack: ack})
	return r.advanced
}

type emitCall struct {
	socketID string
	payload  any
}

type routeCall struct {
	userID  string
	payload any
}

type stubDispatcher struct {
	mu         sync.Mutex
	emitCalls  []emitCall
	routeCalls []routeCall
}

func (d *stubDispatcher) EmitLocal(_ context.Context, socketID string, payload any) error {
	d.mu.Lock()
	d.emitCalls = append(d.emitCalls, emitCall{socketID, payload})
	d.mu.Unlock()
	return nil
}

func (d *stubDispatcher) RouteToUser(_ context.Context, userID string, payload any) error {
	d.mu.Lock()
	d.routeCalls = append(d.routeCalls, routeCall{userID, payload})
	d.mu.Unlock()
	return nil
}

func (d *stubDispatcher) RouteToUsers(context.Context, []string, any) error        { return nil }
func (d *stubDispatcher) RouteToDevice(context.Context, string, string, any) error { return nil }
func (d *stubDispatcher) Route(context.Context, routing.OutboundMessage) (routing.DeliveryOutcome, error) {
	return routing.DeliveryOutcome{}, nil
}

type stubErrors struct{ badRequest int }

func (e *stubErrors) EmitBadRequest(context.Context, string) error {
	e.badRequest++
	return nil
}
func (*stubErrors) EmitInternalError(context.Context, string) error      { return nil }
func (*stubErrors) EmitNotFound(context.Context, string) error           { return nil }
func (*stubErrors) EmitAccessDenied(context.Context, string) error       { return nil }
func (*stubErrors) EmitAccessTokenExpired(context.Context, string) error { return nil }
