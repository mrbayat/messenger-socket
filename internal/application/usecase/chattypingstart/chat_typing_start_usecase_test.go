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
)

type broadcastCall struct {
	chatID    string
	senderID  string
	userIds   []string
	eventName string
	payload   any
}

type stubBroadcaster struct {
	mu    sync.Mutex
	calls []broadcastCall
	err   error
}

func (b *stubBroadcaster) BroadcastToOtherActiveUsers(
	_ context.Context, chatID, senderID string, userIds []string, eventName string, payload any,
) error {
	b.mu.Lock()
	b.calls = append(b.calls, broadcastCall{chatID, senderID, userIds, eventName, payload})
	b.mu.Unlock()
	return b.err
}

const (
	testSocketID = "sock-1"
	testUserID   = "user-1"
	testReceiver = "receiver-9"
)

func newHarness(t *testing.T) (*Service, socketsession.SocketSessionStore, *stubBroadcaster) {
	t.Helper()
	sessions := socketsession.NewSocketSessionStore()
	bc := &stubBroadcaster{}
	return NewService(bc, sessions), sessions, bc
}

func withSession(s socketsession.SocketSessionStore) {
	s.Set(testSocketID, socketsession.UserSessionData{
		UserID: testUserID, DeviceID: "device-1", Role: socketsession.RoleUserMobile,
		Platform: socketsession.PlatformAndroid,
	})
}

func TestTypingStart_InvalidRequestIsSilentNoop(t *testing.T) {
	svc, sessions, bc := newHarness(t)
	withSession(sessions)

	err := svc.Handle(context.Background(), testSocketID, Request{ChatID: "", ChatType: chat.ChatTypeDirect, ReceiverID: testReceiver})
	require.NoError(t, err)
	assert.Empty(t, bc.calls)
}

func TestTypingStart_MissingSessionIsNoop(t *testing.T) {
	svc, _, bc := newHarness(t)
	err := svc.Handle(context.Background(), testSocketID, Request{ChatID: "c1", ChatType: chat.ChatTypeDirect, ReceiverID: testReceiver})
	require.NoError(t, err)
	assert.Empty(t, bc.calls)
}

func TestTypingStart_SuccessBroadcasts(t *testing.T) {
	svc, sessions, bc := newHarness(t)
	withSession(sessions)

	err := svc.Handle(context.Background(), testSocketID, Request{
		ChatID: "c1", ChatType: chat.ChatTypeDirect, ReceiverID: testReceiver, MessageType: chat.MessageTypeImage,
	})
	require.NoError(t, err)

	require.Len(t, bc.calls, 1)
	c := bc.calls[0]
	assert.Equal(t, "c1", c.chatID)
	assert.Equal(t, testUserID, c.senderID)
	assert.Equal(t, []string{testReceiver}, c.userIds)
	assert.Equal(t, event.ChatTypingStart, c.eventName)

	payload := c.payload.(chatevent.ChatTypingStartEvent)
	assert.Equal(t, "c1", payload.ChatID)
	assert.Equal(t, testUserID, payload.SenderID)
	assert.Equal(t, chat.MessageTypeImage, payload.MessageType)
}

func TestTypingStart_DefaultsMessageTypeToText(t *testing.T) {
	svc, sessions, bc := newHarness(t)
	withSession(sessions)

	// MessageType omitted -> Validate normalises to text.
	err := svc.Handle(context.Background(), testSocketID, Request{
		ChatID: "c1", ChatType: chat.ChatTypeDirect, ReceiverID: testReceiver,
	})
	require.NoError(t, err)
	require.Len(t, bc.calls, 1)
	payload := bc.calls[0].payload.(chatevent.ChatTypingStartEvent)
	assert.Equal(t, chat.MessageTypeText, payload.MessageType)
}

func TestTypingStart_PropagatesBroadcastError(t *testing.T) {
	svc, sessions, bc := newHarness(t)
	bc.err = errors.New("broadcast boom")
	withSession(sessions)

	err := svc.Handle(context.Background(), testSocketID, Request{
		ChatID: "c1", ChatType: chat.ChatTypeDirect, ReceiverID: testReceiver,
	})
	require.ErrorIs(t, err, bc.err)
}
