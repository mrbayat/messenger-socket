package chatstateack

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"socket-gateway-service/internal/application/port"
	"socket-gateway-service/internal/domain/messagestate"
	domainuuid "socket-gateway-service/internal/domain/uuid"
)

const (
	m1 = "01900000-0000-7000-8000-000000000001"
	m2 = "01900000-0000-7000-8000-000000000002"
	m3 = "01900000-0000-7000-8000-000000000003"
)

var testAck = messagestate.CursorAck{
	UserID:   "01900000-0000-7000-8000-0000000000a1",
	DeviceID: "device-1",
	PeerID:   "01900000-0000-7000-8000-0000000000b1",
	ChatID:   "chat-0000000000000000000001",
	MsgID:    m2,
}

func TestFixtureIDsAreOrderedV7(t *testing.T) {
	for _, id := range []string{m1, m2, m3} {
		require.True(t, domainuuid.IsValidV7(id), id)
	}
	require.Negative(t, domainuuid.CompareV7(m1, m2))
	require.Negative(t, domainuuid.CompareV7(m2, m3))
}

type stateCall struct {
	userID, chatID string
	deadline       time.Time
	hasDeadline    bool
	remaining      time.Duration
}

type fakeStates struct {
	mu    sync.Mutex
	calls []stateCall
	state messagestate.ChatState
	err   error
	slow  bool
}

func (f *fakeStates) GetChatStates(context.Context, string, int64) (messagestate.ChatStatesPage, error) {
	panic("unexpected GetChatStates")
}

func (f *fakeStates) DeleteChatState(context.Context, string, string) error {
	panic("unexpected DeleteChatState")
}

func (f *fakeStates) PinChatMessage(context.Context, string, string, string, string) error {
	panic("unexpected PinChatMessage")
}

func (f *fakeStates) UnpinChatMessage(context.Context, string, string, string, string) error {
	panic("unexpected UnpinChatMessage")
}

func (f *fakeStates) LockChat(context.Context, string, string) error {
	panic("unexpected LockChat")
}

func (f *fakeStates) UnlockChat(context.Context, string, string) error {
	panic("unexpected UnlockChat")
}
func (f *fakeStates) SetChatArchived(context.Context, string, string, bool) error {
	panic("unexpected SetChatArchived")
}
func (f *fakeStates) SetChatPinned(context.Context, string, string, bool) error {
	panic("unexpected SetChatPinned")
}


func (f *fakeStates) GetChatState(ctx context.Context, userID, chatID string) (messagestate.ChatState, error) {
	dl, ok := ctx.Deadline()
	f.mu.Lock()
	f.calls = append(f.calls, stateCall{userID: userID, chatID: chatID, deadline: dl, hasDeadline: ok, remaining: time.Until(dl)})
	f.mu.Unlock()
	if f.slow {
		<-ctx.Done()
		return messagestate.ChatState{}, fmt.Errorf("%w: %v", port.ErrGRPCTimeout, ctx.Err())
	}
	return f.state, f.err
}

type pubCall struct {
	kind        Kind
	ack         messagestate.CursorAck
	hasDeadline bool
}

type fakePub struct {
	mu    sync.Mutex
	calls []pubCall
	err   error
}

func (f *fakePub) record(ctx context.Context, kind Kind, ack messagestate.CursorAck) error {
	_, ok := ctx.Deadline()
	f.mu.Lock()
	f.calls = append(f.calls, pubCall{kind: kind, ack: ack, hasDeadline: ok})
	f.mu.Unlock()
	return f.err
}

func (f *fakePub) PublishDelivered(ctx context.Context, ack messagestate.CursorAck) error {
	return f.record(ctx, Delivered, ack)
}

func (f *fakePub) PublishSeen(ctx context.Context, ack messagestate.CursorAck) error {
	return f.record(ctx, Seen, ack)
}

func (f *fakePub) PublishMessageNew(context.Context, messagestate.MessageNew) error {
	panic("unexpected PublishMessageNew")
}

func newTestService(states *fakeStates, pub *fakePub) *Service {
	return NewService(states, pub)
}

func ackWith(msgID string) messagestate.CursorAck {
	a := testAck
	a.MsgID = msgID
	return a
}

func TestRecord_ChecksMyRow(t *testing.T) {
	states, pub := &fakeStates{}, &fakePub{}
	newTestService(states, pub).Record(context.Background(), Seen, testAck)

	require.Len(t, states.calls, 1)
	assert.Equal(t, testAck.UserID, states.calls[0].userID)
	assert.Equal(t, testAck.ChatID, states.calls[0].chatID)
}

func TestRecord_Cursor(t *testing.T) {
	cases := []struct {
		name      string
		kind      Kind
		state     messagestate.ChatState
		msgID     string
		published bool
	}{
		{name: "empty state", kind: Seen, msgID: m2, published: true},
		{name: "advanced", kind: Seen, state: messagestate.ChatState{MySeenMsgID: m1}, msgID: m2, published: true},
		{name: "equal", kind: Seen, state: messagestate.ChatState{MySeenMsgID: m2}, msgID: m2, published: false},
		{name: "behind", kind: Seen, state: messagestate.ChatState{MySeenMsgID: m3}, msgID: m2, published: false},
		{name: "delivered equal", kind: Delivered, state: messagestate.ChatState{MyDeliveredMsgID: m2}, msgID: m2, published: false},
		{name: "delivered behind", kind: Delivered, state: messagestate.ChatState{MyDeliveredMsgID: m3}, msgID: m2, published: false},
		// Each kind compares only with its own cursor.
		{name: "delivered ignores my_seen", kind: Delivered, state: messagestate.ChatState{MySeenMsgID: m3}, msgID: m2, published: true},
		{name: "seen ignores my_delivered", kind: Seen, state: messagestate.ChatState{MyDeliveredMsgID: m3}, msgID: m2, published: true},
		// Only the user's own cursors count, never the peer's.
		{name: "seen ignores peer cursors", kind: Seen, state: messagestate.ChatState{PeerSeenMsgID: m3, PeerDeliveredMsgID: m3}, msgID: m2, published: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			pub := &fakePub{}
			got := newTestService(&fakeStates{state: tc.state}, pub).Record(context.Background(), tc.kind, ackWith(tc.msgID))
			assert.Equal(t, tc.published, got)
			if tc.published {
				assert.Len(t, pub.calls, 1)
			} else {
				assert.Empty(t, pub.calls)
			}
		})
	}
}

func TestRecord_PublishesWithMatchingMethodAndFullAck(t *testing.T) {
	for _, kind := range []Kind{Delivered, Seen} {
		t.Run(kind.String(), func(t *testing.T) {
			pub := &fakePub{}
			require.True(t, newTestService(&fakeStates{}, pub).Record(context.Background(), kind, testAck))
			require.Len(t, pub.calls, 1)
			assert.Equal(t, kind, pub.calls[0].kind)
			assert.Equal(t, testAck, pub.calls[0].ack)
		})
	}
}

func TestRecord_FailOpen(t *testing.T) {
	for _, sentinel := range []error{port.ErrGRPCUnavailable, port.ErrGRPCTimeout, port.ErrGRPCInternal} {
		t.Run(sentinel.Error(), func(t *testing.T) {
			pub := &fakePub{}
			states := &fakeStates{err: fmt.Errorf("%w: boom", sentinel)}
			assert.True(t, newTestService(states, pub).Record(context.Background(), Seen, testAck))
			assert.Len(t, pub.calls, 1)
		})
	}
}

func TestRecord_FailOpenSlow(t *testing.T) {
	pub := &fakePub{}
	s := newTestService(&fakeStates{slow: true}, pub)
	s.checkTimeout = 20 * time.Millisecond

	start := time.Now()
	got := s.Record(context.Background(), Delivered, testAck)
	elapsed := time.Since(start)

	assert.True(t, got)
	assert.Less(t, elapsed, 200*time.Millisecond)
	assert.Len(t, pub.calls, 1)
}

func TestRecord_CheckDeadline(t *testing.T) {
	states := &fakeStates{}
	newTestService(states, &fakePub{}).Record(context.Background(), Seen, testAck)

	require.Len(t, states.calls, 1)
	require.True(t, states.calls[0].hasDeadline, "check ran without a deadline")
	assert.Positive(t, states.calls[0].remaining)
	assert.LessOrEqual(t, states.calls[0].remaining, checkTimeout)
}

func TestRecord_CallerDeadlineShorter(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Millisecond)
	defer cancel()
	want, _ := ctx.Deadline()

	states := &fakeStates{}
	s := newTestService(states, &fakePub{})
	s.checkTimeout = time.Hour
	s.Record(ctx, Seen, testAck)

	require.Len(t, states.calls, 1)
	assert.Equal(t, want, states.calls[0].deadline)
}

func TestRecord_PublishUsesCallerContext(t *testing.T) {
	pub := &fakePub{}
	require.True(t, newTestService(&fakeStates{}, pub).Record(context.Background(), Seen, testAck))
	require.Len(t, pub.calls, 1)
	assert.False(t, pub.calls[0].hasDeadline, "publish got the check's deadline")
}

func TestRecord_PublishErrorStillAdvanced(t *testing.T) {
	pub := &fakePub{err: errors.New("broker down")}
	assert.True(t, newTestService(&fakeStates{}, pub).Record(context.Background(), Delivered, testAck))
	assert.Len(t, pub.calls, 1)
}

func TestRecord_InvalidKindPanics(t *testing.T) {
	s := newTestService(&fakeStates{}, &fakePub{})
	require.Panics(t, func() { s.Record(context.Background(), 0, testAck) })
	require.Panics(t, func() { s.Record(context.Background(), Seen+1, testAck) })
}
