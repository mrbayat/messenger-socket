package identify

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"socket-gateway-service/internal/application/port"
	"socket-gateway-service/internal/domain/messagestate"
)

type getChatStatesCall struct {
	userID         string
	updatedAfterMs int64
	deadline       time.Duration
	hasDeadline    bool
}

type fakeChatStateClient struct {
	page  messagestate.ChatStatesPage
	err   error
	calls []getChatStatesCall
}

func (f *fakeChatStateClient) GetChatStates(ctx context.Context, userID string, updatedAfterMs int64) (messagestate.ChatStatesPage, error) {
	dl, ok := ctx.Deadline()
	f.calls = append(f.calls, getChatStatesCall{
		userID:         userID,
		updatedAfterMs: updatedAfterMs,
		deadline:       time.Until(dl),
		hasDeadline:    ok,
	})
	return f.page, f.err
}

func (f *fakeChatStateClient) GetChatState(context.Context, string, string) (messagestate.ChatState, error) {
	panic("identify must not call GetChatState")
}

func (f *fakeChatStateClient) DeleteChatState(context.Context, string, string) error {
	panic("identify must not call DeleteChatState")
}

func (f *fakeChatStateClient) PinChatMessage(context.Context, string, string, string, string) error {
	panic("identify must not call PinChatMessage")
}

func (f *fakeChatStateClient) UnpinChatMessage(context.Context, string, string, string, string) error {
	panic("identify must not call UnpinChatMessage")
}

func (f *fakeChatStateClient) LockChat(context.Context, string, string) error {
	panic("identify must not call LockChat")
}

func (f *fakeChatStateClient) UnlockChat(context.Context, string, string) error {
	panic("identify must not call UnlockChat")
}
func (f *fakeChatStateClient) SetChatArchived(context.Context, string, string, bool) error {
	panic("unexpected SetChatArchived")
}
func (f *fakeChatStateClient) SetChatPinned(context.Context, string, string, bool) error {
	panic("unexpected SetChatPinned")
}


const (
	userID      = "user-1"
	clientToken = int64(1_760_000_000_000)
	serverToken = int64(1_760_000_060_000)
)

func TestFetchChatStates_MapsEveryField(t *testing.T) {
	c := &fakeChatStateClient{page: messagestate.ChatStatesPage{
		States: []messagestate.ChatState{
			{ChatID: "chat-b", PeerSeenMsgID: "ps-b", PeerDeliveredMsgID: "pd-b", MySeenMsgID: "ms-b", MyDeliveredMsgID: "md-b", UnreadCount: 7, PinnedMsgIDs: []string{"pin-b"}, Locked: true, Archived: true, Pinned: true},
			{ChatID: "chat-a", PeerSeenMsgID: "ps-a", PeerDeliveredMsgID: "pd-a", MySeenMsgID: "ms-a", MyDeliveredMsgID: "md-a", UnreadCount: 0},
		},
		NextUpdatedAfterMs: serverToken,
	}}

	got, next := fetchChatStates(context.Background(), c, userID, clientToken)

	assert.Equal(t, []IdentifyAckChatState{
		{ChatID: "chat-b", PeerSeenMsgID: "ps-b", PeerDeliveredMsgID: "pd-b", MySeenMsgID: "ms-b", MyDeliveredMsgID: "md-b", UnreadCount: 7, PinnedMsgIDs: []string{"pin-b"}, Locked: true, Archived: true, Pinned: true},
		{ChatID: "chat-a", PeerSeenMsgID: "ps-a", PeerDeliveredMsgID: "pd-a", MySeenMsgID: "ms-a", MyDeliveredMsgID: "md-a", UnreadCount: 0, PinnedMsgIDs: []string{}, Locked: false},
	}, got)
	assert.Equal(t, serverToken, next)
}

func TestFetchChatStates_PassesArgsThrough(t *testing.T) {
	for _, token := range []int64{0, clientToken} {
		t.Run(fmt.Sprint(token), func(t *testing.T) {
			c := &fakeChatStateClient{page: messagestate.ChatStatesPage{States: []messagestate.ChatState{}}}
			fetchChatStates(context.Background(), c, userID, token)

			require.Len(t, c.calls, 1)
			assert.Equal(t, userID, c.calls[0].userID)
			assert.Equal(t, token, c.calls[0].updatedAfterMs)
		})
	}
}

func TestFetchChatStates_EmptyAnswer(t *testing.T) {
	c := &fakeChatStateClient{page: messagestate.ChatStatesPage{States: []messagestate.ChatState{}, NextUpdatedAfterMs: serverToken}}

	got, next := fetchChatStates(context.Background(), c, userID, clientToken)

	require.NotNil(t, got)
	assert.Empty(t, got)
	assert.Equal(t, serverToken, next)
}

func TestFetchChatStates_ErrorKeepsClientToken(t *testing.T) {
	for _, sentinel := range []error{port.ErrGRPCUnavailable, port.ErrGRPCTimeout, port.ErrGRPCInternal} {
		t.Run(sentinel.Error(), func(t *testing.T) {
			c := &fakeChatStateClient{
				page: messagestate.ChatStatesPage{NextUpdatedAfterMs: serverToken},
				err:  fmt.Errorf("%w: GetChatStates", sentinel),
			}

			got, next := fetchChatStates(context.Background(), c, userID, clientToken)

			require.NotNil(t, got)
			assert.Empty(t, got)
			assert.Equal(t, clientToken, next)
		})
	}
}

func TestFetchChatStates_BoundsTheCall(t *testing.T) {
	c := &fakeChatStateClient{page: messagestate.ChatStatesPage{States: []messagestate.ChatState{}}}
	fetchChatStates(context.Background(), c, userID, 0)

	require.Len(t, c.calls, 1)
	require.True(t, c.calls[0].hasDeadline)
	assert.LessOrEqual(t, c.calls[0].deadline, chatStatesTimeout)
	assert.Positive(t, c.calls[0].deadline)
}
