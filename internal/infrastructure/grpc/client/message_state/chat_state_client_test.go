package messagestate

import (
	"context"
	"encoding/json"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"

	"socket-gateway-service/internal/application/port"
	domain "socket-gateway-service/internal/domain/messagestate"
	grpcpb "socket-gateway-service/internal/infrastructure/grpc/gen/message_state/v1"
)

// --- fake stub ---------------------------------------------------------

type fakeChatStateStub struct {
	gotStates *grpcpb.GetChatStatesRequest
	gotState  *grpcpb.GetChatStateRequest
	gotDelete *grpcpb.DeleteChatStateRequest
	gotPin    *grpcpb.PinChatMessageRequest
	gotUnpin  *grpcpb.UnpinChatMessageRequest
	gotLock     *grpcpb.LockChatRequest
	gotUnlock   *grpcpb.UnlockChatRequest
	gotArchived *grpcpb.SetChatArchivedRequest
	gotPinned   *grpcpb.SetChatPinnedRequest
	calls       int

	hadDeadline bool
	deadline    time.Time

	statesResp *grpcpb.GetChatStatesResponse
	stateResp  *grpcpb.GetChatStateResponse
	err        error
}

func (f *fakeChatStateStub) record(ctx context.Context) {
	f.calls++
	f.deadline, f.hadDeadline = ctx.Deadline()
}

func (f *fakeChatStateStub) GetChatStates(ctx context.Context, in *grpcpb.GetChatStatesRequest, _ ...grpc.CallOption) (*grpcpb.GetChatStatesResponse, error) {
	f.record(ctx)
	f.gotStates = in
	return f.statesResp, f.err
}

func (f *fakeChatStateStub) GetChatState(ctx context.Context, in *grpcpb.GetChatStateRequest, _ ...grpc.CallOption) (*grpcpb.GetChatStateResponse, error) {
	f.record(ctx)
	f.gotState = in
	return f.stateResp, f.err
}

func (f *fakeChatStateStub) DeleteChatState(ctx context.Context, in *grpcpb.DeleteChatStateRequest, _ ...grpc.CallOption) (*grpcpb.DeleteChatStateResponse, error) {
	f.record(ctx)
	f.gotDelete = in
	if f.err != nil {
		return nil, f.err
	}
	return &grpcpb.DeleteChatStateResponse{}, nil
}

func (f *fakeChatStateStub) PinChatMessage(ctx context.Context, in *grpcpb.PinChatMessageRequest, _ ...grpc.CallOption) (*grpcpb.PinChatMessageResponse, error) {
	f.record(ctx)
	f.gotPin = in
	if f.err != nil {
		return nil, f.err
	}
	return &grpcpb.PinChatMessageResponse{}, nil
}

func (f *fakeChatStateStub) UnpinChatMessage(ctx context.Context, in *grpcpb.UnpinChatMessageRequest, _ ...grpc.CallOption) (*grpcpb.UnpinChatMessageResponse, error) {
	f.record(ctx)
	f.gotUnpin = in
	if f.err != nil {
		return nil, f.err
	}
	return &grpcpb.UnpinChatMessageResponse{}, nil
}

func (f *fakeChatStateStub) LockChat(ctx context.Context, in *grpcpb.LockChatRequest, _ ...grpc.CallOption) (*grpcpb.LockChatResponse, error) {
	f.record(ctx)
	f.gotLock = in
	if f.err != nil {
		return nil, f.err
	}
	return &grpcpb.LockChatResponse{}, nil
}

func (f *fakeChatStateStub) UnlockChat(ctx context.Context, in *grpcpb.UnlockChatRequest, _ ...grpc.CallOption) (*grpcpb.UnlockChatResponse, error) {
	f.record(ctx)
	f.gotUnlock = in
	if f.err != nil {
		return nil, f.err
	}
	return &grpcpb.UnlockChatResponse{}, nil
}

func (f *fakeChatStateStub) SetChatArchived(ctx context.Context, in *grpcpb.SetChatArchivedRequest, _ ...grpc.CallOption) (*grpcpb.SetChatArchivedResponse, error) {
	f.record(ctx)
	f.gotArchived = in
	if f.err != nil {
		return nil, f.err
	}
	return &grpcpb.SetChatArchivedResponse{}, nil
}

func (f *fakeChatStateStub) SetChatPinned(ctx context.Context, in *grpcpb.SetChatPinnedRequest, _ ...grpc.CallOption) (*grpcpb.SetChatPinnedResponse, error) {
	f.record(ctx)
	f.gotPinned = in
	if f.err != nil {
		return nil, f.err
	}
	return &grpcpb.SetChatPinnedResponse{}, nil
}

func newChatStateTestClient(stub grpcpb.ChatStateServiceClient) *ChatStateClient {
	return &ChatStateClient{stub: stub, timeout: time.Second}
}

func fullState(chatID string, n int64) *grpcpb.ChatState {
	return &grpcpb.ChatState{
		ChatId:             chatID,
		PeerSeenMsgId:      chatID + "-peer-seen",
		PeerDeliveredMsgId: chatID + "-peer-delivered",
		MySeenMsgId:        chatID + "-my-seen",
		MyDeliveredMsgId:   chatID + "-my-delivered",
		UnreadCount:        n,
		PinnedMsgIds:       []string{chatID + "-pinned"},
		Locked:             true,
		Archived:           true,
		Pinned:             true,
	}
}

func fullDomainState(chatID string, n int64) domain.ChatState {
	return domain.ChatState{
		ChatID:             chatID,
		PeerSeenMsgID:      chatID + "-peer-seen",
		PeerDeliveredMsgID: chatID + "-peer-delivered",
		MySeenMsgID:        chatID + "-my-seen",
		MyDeliveredMsgID:   chatID + "-my-delivered",
		UnreadCount:        n,
		PinnedMsgIDs:       []string{chatID + "-pinned"},
		Locked:             true,
		Archived:           true,
		Pinned:             true,
	}
}

func TestGetChatStates_MapsRequestAndEveryFieldInOrder(t *testing.T) {
	stub := &fakeChatStateStub{statesResp: &grpcpb.GetChatStatesResponse{
		States:             []*grpcpb.ChatState{fullState("c2", 7), fullState("c1", 3)},
		NextUpdatedAfterMs: 1_700_000_000_123,
	}}
	c := newChatStateTestClient(stub)

	page, err := c.GetChatStates(context.Background(), "u1", 1_699_999_999_000)
	require.NoError(t, err)

	assert.Equal(t, "u1", stub.gotStates.GetUserId())
	assert.Equal(t, int64(1_699_999_999_000), stub.gotStates.GetUpdatedAfterMs())
	assert.Equal(t, domain.ChatStatesPage{
		States:             []domain.ChatState{fullDomainState("c2", 7), fullDomainState("c1", 3)},
		NextUpdatedAfterMs: 1_700_000_000_123,
	}, page)
}

func TestGetChatStates_ZeroTokenIsSentAndZeroNextIsKept(t *testing.T) {
	stub := &fakeChatStateStub{statesResp: &grpcpb.GetChatStatesResponse{
		States:             []*grpcpb.ChatState{fullState("c1", 1)},
		NextUpdatedAfterMs: 0,
	}}
	c := newChatStateTestClient(stub)

	page, err := c.GetChatStates(context.Background(), "u1", 0)
	require.NoError(t, err)

	assert.Equal(t, int64(0), stub.gotStates.GetUpdatedAfterMs())
	assert.Equal(t, int64(0), page.NextUpdatedAfterMs)
}

func TestGetChatStates_EmptyResponseIsEmptyNonNilSlice(t *testing.T) {
	stub := &fakeChatStateStub{statesResp: &grpcpb.GetChatStatesResponse{}}
	c := newChatStateTestClient(stub)

	page, err := c.GetChatStates(context.Background(), "u1", 0)
	require.NoError(t, err)

	require.NotNil(t, page.States)
	assert.Empty(t, page.States)
	raw, err := json.Marshal(page.States)
	require.NoError(t, err)
	assert.Equal(t, "[]", string(raw))
}

func TestGetChatStates_SkipsNilEntries(t *testing.T) {
	stub := &fakeChatStateStub{statesResp: &grpcpb.GetChatStatesResponse{
		States: []*grpcpb.ChatState{nil, fullState("c1", 2)},
	}}
	c := newChatStateTestClient(stub)

	page, err := c.GetChatStates(context.Background(), "u1", 0)
	require.NoError(t, err)
	assert.Equal(t, []domain.ChatState{fullDomainState("c1", 2)}, page.States)
}

func TestGetChatState_MapsRequestAndEveryField(t *testing.T) {
	stub := &fakeChatStateStub{stateResp: &grpcpb.GetChatStateResponse{State: fullState("c1", 9)}}
	c := newChatStateTestClient(stub)

	got, err := c.GetChatState(context.Background(), "u1", "c1")
	require.NoError(t, err)

	assert.Equal(t, "u1", stub.gotState.GetUserId())
	assert.Equal(t, "c1", stub.gotState.GetChatId())
	assert.Equal(t, fullDomainState("c1", 9), got)
}

func TestGetChatState_ChatWithoutStateIsNotAnError(t *testing.T) {
	stub := &fakeChatStateStub{stateResp: &grpcpb.GetChatStateResponse{State: &grpcpb.ChatState{ChatId: "c1"}}}
	c := newChatStateTestClient(stub)

	got, err := c.GetChatState(context.Background(), "u1", "c1")
	require.NoError(t, err)
	assert.Equal(t, domain.ChatState{ChatID: "c1", PinnedMsgIDs: []string{}}, got)
}

func TestGetChatState_NilStateIsInternalError(t *testing.T) {
	stub := &fakeChatStateStub{stateResp: &grpcpb.GetChatStateResponse{}}
	c := newChatStateTestClient(stub)

	got, err := c.GetChatState(context.Background(), "u1", "c1")
	require.Error(t, err)
	assert.ErrorIs(t, err, port.ErrGRPCInternal)
	assert.Equal(t, domain.ChatState{}, got)
}

func TestGetChatState_MismatchedChatIDIsInternalError(t *testing.T) {
	stub := &fakeChatStateStub{stateResp: &grpcpb.GetChatStateResponse{State: fullState("c2", 1)}}
	c := newChatStateTestClient(stub)

	got, err := c.GetChatState(context.Background(), "u1", "c1")
	require.Error(t, err)
	assert.ErrorIs(t, err, port.ErrGRPCInternal)
	assert.Equal(t, domain.ChatState{}, got)
}

func TestDeleteChatState_MapsRequest(t *testing.T) {
	stub := &fakeChatStateStub{}
	c := newChatStateTestClient(stub)

	require.NoError(t, c.DeleteChatState(context.Background(), "u1", "c1"))

	assert.Equal(t, 1, stub.calls)
	assert.Equal(t, "u1", stub.gotDelete.GetUserId())
	assert.Equal(t, "c1", stub.gotDelete.GetChatId())
}

func TestPinChatMessage_MapsRequest(t *testing.T) {
	stub := &fakeChatStateStub{}
	c := newChatStateTestClient(stub)

	require.NoError(t, c.PinChatMessage(context.Background(), "c1", "m1", "sender", "receiver"))

	assert.Equal(t, 1, stub.calls)
	assert.Equal(t, "c1", stub.gotPin.GetChatId())
	assert.Equal(t, "m1", stub.gotPin.GetMessageId())
	assert.Equal(t, "sender", stub.gotPin.GetSenderUserId())
	assert.Equal(t, "receiver", stub.gotPin.GetReceiverUserId())
}

func TestUnpinChatMessage_MapsRequest(t *testing.T) {
	stub := &fakeChatStateStub{}
	c := newChatStateTestClient(stub)

	require.NoError(t, c.UnpinChatMessage(context.Background(), "c1", "m1", "sender", "receiver"))

	assert.Equal(t, 1, stub.calls)
	assert.Equal(t, "c1", stub.gotUnpin.GetChatId())
	assert.Equal(t, "m1", stub.gotUnpin.GetMessageId())
	assert.Equal(t, "sender", stub.gotUnpin.GetSenderUserId())
	assert.Equal(t, "receiver", stub.gotUnpin.GetReceiverUserId())
}

func TestUnpinChatMessage_EmptyReceiverAllowed(t *testing.T) {
	stub := &fakeChatStateStub{}
	c := newChatStateTestClient(stub)

	require.NoError(t, c.UnpinChatMessage(context.Background(), "c1", "m1", "sender", ""))
	assert.Equal(t, 1, stub.calls)
	assert.Empty(t, stub.gotUnpin.GetReceiverUserId())
}

func TestLockChat_MapsRequest(t *testing.T) {
	stub := &fakeChatStateStub{}
	c := newChatStateTestClient(stub)

	require.NoError(t, c.LockChat(context.Background(), "u1", "c1"))

	assert.Equal(t, 1, stub.calls)
	assert.Equal(t, "u1", stub.gotLock.GetUserId())
	assert.Equal(t, "c1", stub.gotLock.GetChatId())
}

func TestUnlockChat_MapsRequest(t *testing.T) {
	stub := &fakeChatStateStub{}
	c := newChatStateTestClient(stub)

	require.NoError(t, c.UnlockChat(context.Background(), "u1", "c1"))

	assert.Equal(t, 1, stub.calls)
	assert.Equal(t, "u1", stub.gotUnlock.GetUserId())
	assert.Equal(t, "c1", stub.gotUnlock.GetChatId())
}

func TestSetChatArchived_MapsRequest(t *testing.T) {
	stub := &fakeChatStateStub{}
	c := newChatStateTestClient(stub)

	require.NoError(t, c.SetChatArchived(context.Background(), "u1", "c1", true))

	assert.Equal(t, 1, stub.calls)
	assert.Equal(t, "u1", stub.gotArchived.GetUserId())
	assert.Equal(t, "c1", stub.gotArchived.GetChatId())
	assert.True(t, stub.gotArchived.GetArchived())
}

func TestSetChatPinned_MapsRequest(t *testing.T) {
	stub := &fakeChatStateStub{}
	c := newChatStateTestClient(stub)

	require.NoError(t, c.SetChatPinned(context.Background(), "u1", "c1", true))

	assert.Equal(t, 1, stub.calls)
	assert.Equal(t, "u1", stub.gotPinned.GetUserId())
	assert.Equal(t, "c1", stub.gotPinned.GetChatId())
	assert.True(t, stub.gotPinned.GetPinned())
}

func TestChatStateClient_InvalidInputFailsWithoutCallingStub(t *testing.T) {
	cases := []struct {
		name string
		call func(*ChatStateClient) error
	}{
		{"GetChatStates empty userID", func(c *ChatStateClient) error {
			_, err := c.GetChatStates(context.Background(), "", 0)
			return err
		}},
		{"GetChatStates negative token", func(c *ChatStateClient) error {
			_, err := c.GetChatStates(context.Background(), "u1", -1)
			return err
		}},
		{"GetChatState empty userID", func(c *ChatStateClient) error {
			_, err := c.GetChatState(context.Background(), "", "c1")
			return err
		}},
		{"GetChatState empty chatID", func(c *ChatStateClient) error {
			_, err := c.GetChatState(context.Background(), "u1", "")
			return err
		}},
		{"DeleteChatState empty userID", func(c *ChatStateClient) error {
			return c.DeleteChatState(context.Background(), "", "c1")
		}},
		{"DeleteChatState empty chatID", func(c *ChatStateClient) error {
			return c.DeleteChatState(context.Background(), "u1", "")
		}},
		{"PinChatMessage empty chatID", func(c *ChatStateClient) error {
			return c.PinChatMessage(context.Background(), "", "m1", "s", "r")
		}},
		{"PinChatMessage empty messageID", func(c *ChatStateClient) error {
			return c.PinChatMessage(context.Background(), "c1", "", "s", "r")
		}},
		{"PinChatMessage empty senderUserID", func(c *ChatStateClient) error {
			return c.PinChatMessage(context.Background(), "c1", "m1", "", "r")
		}},
		{"PinChatMessage empty receiverUserID", func(c *ChatStateClient) error {
			return c.PinChatMessage(context.Background(), "c1", "m1", "s", "")
		}},
		{"UnpinChatMessage empty chatID", func(c *ChatStateClient) error {
			return c.UnpinChatMessage(context.Background(), "", "m1", "s", "r")
		}},
		{"UnpinChatMessage empty messageID", func(c *ChatStateClient) error {
			return c.UnpinChatMessage(context.Background(), "c1", "", "s", "r")
		}},
		{"UnpinChatMessage empty senderUserID", func(c *ChatStateClient) error {
			return c.UnpinChatMessage(context.Background(), "c1", "m1", "", "r")
		}},
		{"LockChat empty userID", func(c *ChatStateClient) error {
			return c.LockChat(context.Background(), "", "c1")
		}},
		{"LockChat empty chatID", func(c *ChatStateClient) error {
			return c.LockChat(context.Background(), "u1", "")
		}},
		{"UnlockChat empty userID", func(c *ChatStateClient) error {
			return c.UnlockChat(context.Background(), "", "c1")
		}},
		{"UnlockChat empty chatID", func(c *ChatStateClient) error {
			return c.UnlockChat(context.Background(), "u1", "")
		}},
		{"SetChatArchived empty userID", func(c *ChatStateClient) error {
			return c.SetChatArchived(context.Background(), "", "c1", true)
		}},
		{"SetChatArchived empty chatID", func(c *ChatStateClient) error {
			return c.SetChatArchived(context.Background(), "u1", "", true)
		}},
		{"SetChatPinned empty userID", func(c *ChatStateClient) error {
			return c.SetChatPinned(context.Background(), "", "c1", true)
		}},
		{"SetChatPinned empty chatID", func(c *ChatStateClient) error {
			return c.SetChatPinned(context.Background(), "u1", "", true)
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			stub := &fakeChatStateStub{}
			err := tc.call(newChatStateTestClient(stub))
			require.Error(t, err)
			assert.ErrorIs(t, err, port.ErrGRPCInvalidArgument)
			assert.Zero(t, stub.calls, "stub must not be called")
		})
	}
}

func TestChatStateClient_GRPCErrorsMapToPortSentinels(t *testing.T) {
	codesToSentinel := []struct {
		code codes.Code
		want error
	}{
		{codes.Unavailable, port.ErrGRPCUnavailable},
		{codes.InvalidArgument, port.ErrGRPCInvalidArgument},
		{codes.DeadlineExceeded, port.ErrGRPCTimeout},
		{codes.Internal, port.ErrGRPCInternal},
	}
	methods := []struct {
		name string
		call func(*ChatStateClient) error
	}{
		{"GetChatStates", func(c *ChatStateClient) error {
			_, err := c.GetChatStates(context.Background(), "u1", 0)
			return err
		}},
		{"GetChatState", func(c *ChatStateClient) error {
			_, err := c.GetChatState(context.Background(), "u1", "c1")
			return err
		}},
		{"DeleteChatState", func(c *ChatStateClient) error {
			return c.DeleteChatState(context.Background(), "u1", "c1")
		}},
		{"PinChatMessage", func(c *ChatStateClient) error {
			return c.PinChatMessage(context.Background(), "c1", "m1", "s", "r")
		}},
		{"UnpinChatMessage", func(c *ChatStateClient) error {
			return c.UnpinChatMessage(context.Background(), "c1", "m1", "s", "r")
		}},
		{"LockChat", func(c *ChatStateClient) error {
			return c.LockChat(context.Background(), "u1", "c1")
		}},
		{"UnlockChat", func(c *ChatStateClient) error {
			return c.UnlockChat(context.Background(), "u1", "c1")
		}},
		{"SetChatArchived", func(c *ChatStateClient) error {
			return c.SetChatArchived(context.Background(), "u1", "c1", true)
		}},
		{"SetChatPinned", func(c *ChatStateClient) error {
			return c.SetChatPinned(context.Background(), "u1", "c1", true)
		}},
	}
	for _, m := range methods {
		for _, tc := range codesToSentinel {
			t.Run(m.name+"/"+tc.code.String(), func(t *testing.T) {
				stub := &fakeChatStateStub{err: status.Error(tc.code, "boom")}
				err := m.call(newChatStateTestClient(stub))
				require.Error(t, err)
				assert.ErrorIs(t, err, tc.want)
				_, isStatus := status.FromError(err)
				assert.False(t, isStatus, "raw gRPC status must not leak to the application layer")
			})
		}
	}
}

func TestChatStateClient_DefaultDeadlineWhenCallerHasNone(t *testing.T) {
	stub := &fakeChatStateStub{
		statesResp: &grpcpb.GetChatStatesResponse{},
		stateResp:  &grpcpb.GetChatStateResponse{State: &grpcpb.ChatState{ChatId: "c1"}},
	}
	c := newChatStateTestClient(stub)

	_, err := c.GetChatStates(context.Background(), "u1", 0)
	require.NoError(t, err)
	assert.True(t, stub.hadDeadline, "GetChatStates: default timeout applied")

	stub.hadDeadline = false
	_, err = c.GetChatState(context.Background(), "u1", "c1")
	require.NoError(t, err)
	assert.True(t, stub.hadDeadline, "GetChatState: default timeout applied")

	stub.hadDeadline = false
	require.NoError(t, c.DeleteChatState(context.Background(), "u1", "c1"))
	assert.True(t, stub.hadDeadline, "DeleteChatState: default timeout applied")

	stub.hadDeadline = false
	require.NoError(t, c.PinChatMessage(context.Background(), "c1", "m1", "s", "r"))
	assert.True(t, stub.hadDeadline, "PinChatMessage: default timeout applied")

	stub.hadDeadline = false
	require.NoError(t, c.UnpinChatMessage(context.Background(), "c1", "m1", "s", "r"))
	assert.True(t, stub.hadDeadline, "UnpinChatMessage: default timeout applied")

	stub.hadDeadline = false
	require.NoError(t, c.LockChat(context.Background(), "u1", "c1"))
	assert.True(t, stub.hadDeadline, "LockChat: default timeout applied")

	stub.hadDeadline = false
	require.NoError(t, c.UnlockChat(context.Background(), "u1", "c1"))
	assert.True(t, stub.hadDeadline, "UnlockChat: default timeout applied")

	stub.hadDeadline = false
	require.NoError(t, c.SetChatArchived(context.Background(), "u1", "c1", true))
	assert.True(t, stub.hadDeadline, "SetChatArchived: default timeout applied")

	stub.hadDeadline = false
	require.NoError(t, c.SetChatPinned(context.Background(), "u1", "c1", false))
	assert.True(t, stub.hadDeadline, "SetChatPinned: default timeout applied")
}

func TestChatStateClient_CallerDeadlineIsKept(t *testing.T) {
	stub := &fakeChatStateStub{
		statesResp: &grpcpb.GetChatStatesResponse{},
		stateResp:  &grpcpb.GetChatStateResponse{State: &grpcpb.ChatState{ChatId: "c1"}},
	}
	c := &ChatStateClient{stub: stub, timeout: time.Hour}

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	want, _ := ctx.Deadline()

	_, err := c.GetChatStates(ctx, "u1", 0)
	require.NoError(t, err)
	require.True(t, stub.hadDeadline)
	assert.True(t, stub.deadline.Equal(want), "GetChatStates: deadline %v, want the caller's %v", stub.deadline, want)

	_, err = c.GetChatState(ctx, "u1", "c1")
	require.NoError(t, err)
	require.True(t, stub.hadDeadline)
	assert.True(t, stub.deadline.Equal(want), "GetChatState: deadline %v, want the caller's %v", stub.deadline, want)

	require.NoError(t, c.DeleteChatState(ctx, "u1", "c1"))
	require.True(t, stub.hadDeadline)
	assert.True(t, stub.deadline.Equal(want), "DeleteChatState: deadline %v, want the caller's %v", stub.deadline, want)

	require.NoError(t, c.PinChatMessage(ctx, "c1", "m1", "s", "r"))
	require.True(t, stub.hadDeadline)
	assert.True(t, stub.deadline.Equal(want), "PinChatMessage: deadline %v, want the caller's %v", stub.deadline, want)

	require.NoError(t, c.UnpinChatMessage(ctx, "c1", "m1", "s", "r"))
	require.True(t, stub.hadDeadline)
	assert.True(t, stub.deadline.Equal(want), "UnpinChatMessage: deadline %v, want the caller's %v", stub.deadline, want)

	require.NoError(t, c.LockChat(ctx, "u1", "c1"))
	require.True(t, stub.hadDeadline)
	assert.True(t, stub.deadline.Equal(want), "LockChat: deadline %v, want the caller's %v", stub.deadline, want)

	require.NoError(t, c.UnlockChat(ctx, "u1", "c1"))
	require.True(t, stub.hadDeadline)
	assert.True(t, stub.deadline.Equal(want), "UnlockChat: deadline %v, want the caller's %v", stub.deadline, want)

	require.NoError(t, c.SetChatArchived(ctx, "u1", "c1", true))
	require.True(t, stub.hadDeadline)
	assert.True(t, stub.deadline.Equal(want), "SetChatArchived: deadline %v, want the caller's %v", stub.deadline, want)

	require.NoError(t, c.SetChatPinned(ctx, "u1", "c1", false))
	require.True(t, stub.hadDeadline)
	assert.True(t, stub.deadline.Equal(want), "SetChatPinned: deadline %v, want the caller's %v", stub.deadline, want)
}

// --- end to end over bufconn -------------------------------------------

type chatStateServer struct {
	grpcpb.UnimplementedChatStateServiceServer
	state *grpcpb.ChatState
	err   error
}

func (s *chatStateServer) GetChatStates(context.Context, *grpcpb.GetChatStatesRequest) (*grpcpb.GetChatStatesResponse, error) {
	if s.err != nil {
		return nil, s.err
	}
	return &grpcpb.GetChatStatesResponse{States: []*grpcpb.ChatState{s.state}, NextUpdatedAfterMs: 42}, nil
}

func (s *chatStateServer) GetChatState(_ context.Context, in *grpcpb.GetChatStateRequest) (*grpcpb.GetChatStateResponse, error) {
	if s.err != nil {
		return nil, s.err
	}
	return &grpcpb.GetChatStateResponse{State: s.state}, nil
}

func (s *chatStateServer) DeleteChatState(context.Context, *grpcpb.DeleteChatStateRequest) (*grpcpb.DeleteChatStateResponse, error) {
	if s.err != nil {
		return nil, s.err
	}
	return &grpcpb.DeleteChatStateResponse{}, nil
}

func (s *chatStateServer) PinChatMessage(context.Context, *grpcpb.PinChatMessageRequest) (*grpcpb.PinChatMessageResponse, error) {
	if s.err != nil {
		return nil, s.err
	}
	return &grpcpb.PinChatMessageResponse{}, nil
}

func (s *chatStateServer) UnpinChatMessage(context.Context, *grpcpb.UnpinChatMessageRequest) (*grpcpb.UnpinChatMessageResponse, error) {
	if s.err != nil {
		return nil, s.err
	}
	return &grpcpb.UnpinChatMessageResponse{}, nil
}

func (s *chatStateServer) LockChat(context.Context, *grpcpb.LockChatRequest) (*grpcpb.LockChatResponse, error) {
	if s.err != nil {
		return nil, s.err
	}
	return &grpcpb.LockChatResponse{}, nil
}

func (s *chatStateServer) UnlockChat(context.Context, *grpcpb.UnlockChatRequest) (*grpcpb.UnlockChatResponse, error) {
	if s.err != nil {
		return nil, s.err
	}
	return &grpcpb.UnlockChatResponse{}, nil
}

// startBufconn serves impl in memory and returns a client on the real
// generated stub plus the full method names the server saw.
func startBufconn(t *testing.T, impl grpcpb.ChatStateServiceServer) (*ChatStateClient, func() []string) {
	t.Helper()
	var mu sync.Mutex
	var methods []string
	record := func(ctx context.Context, req any, info *grpc.UnaryServerInfo, h grpc.UnaryHandler) (any, error) {
		mu.Lock()
		methods = append(methods, info.FullMethod)
		mu.Unlock()
		return h(ctx, req)
	}

	lis := bufconn.Listen(1 << 20)
	srv := grpc.NewServer(grpc.UnaryInterceptor(record))
	grpcpb.RegisterChatStateServiceServer(srv, impl)
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(func() {
		srv.Stop()
		_ = lis.Close()
	})

	conn, err := grpc.NewClient("passthrough:///bufnet",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) }),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })

	c := &ChatStateClient{stub: grpcpb.NewChatStateServiceClient(conn), timeout: time.Second}
	return c, func() []string {
		mu.Lock()
		defer mu.Unlock()
		return append([]string(nil), methods...)
	}
}

func TestChatStateClient_Bufconn_WireMethodNames(t *testing.T) {
	c, seen := startBufconn(t, &chatStateServer{state: &grpcpb.ChatState{ChatId: "c1"}})

	_, err := c.GetChatStates(context.Background(), "u1", 0)
	require.NoError(t, err)
	_, err = c.GetChatState(context.Background(), "u1", "c1")
	require.NoError(t, err)
	require.NoError(t, c.DeleteChatState(context.Background(), "u1", "c1"))
	require.NoError(t, c.PinChatMessage(context.Background(), "c1", "m1", "s", "r"))
	require.NoError(t, c.UnpinChatMessage(context.Background(), "c1", "m1", "s", "r"))
	require.NoError(t, c.LockChat(context.Background(), "u1", "c1"))
	require.NoError(t, c.UnlockChat(context.Background(), "u1", "c1"))

	assert.Equal(t, []string{
		"/messagestate.v1.ChatStateService/GetChatStates",
		"/messagestate.v1.ChatStateService/GetChatState",
		"/messagestate.v1.ChatStateService/DeleteChatState",
		"/messagestate.v1.ChatStateService/PinChatMessage",
		"/messagestate.v1.ChatStateService/UnpinChatMessage",
		"/messagestate.v1.ChatStateService/LockChat",
		"/messagestate.v1.ChatStateService/UnlockChat",
	}, seen())
}

func TestChatStateClient_Bufconn_RoundTripsEveryField(t *testing.T) {
	const bigUnread = int64(1)<<31 + 5
	c, _ := startBufconn(t, &chatStateServer{state: fullState("c1", bigUnread)})

	page, err := c.GetChatStates(context.Background(), "u1", 0)
	require.NoError(t, err)
	assert.Equal(t, domain.ChatStatesPage{States: []domain.ChatState{fullDomainState("c1", bigUnread)}, NextUpdatedAfterMs: 42}, page)

	got, err := c.GetChatState(context.Background(), "u1", "c1")
	require.NoError(t, err)
	assert.Equal(t, fullDomainState("c1", bigUnread), got)
}

func TestChatStateClient_Bufconn_ServerErrorIsMapped(t *testing.T) {
	c, _ := startBufconn(t, &chatStateServer{err: status.Error(codes.InvalidArgument, "bad user_id")})

	_, err := c.GetChatStates(context.Background(), "u1", 0)
	assert.ErrorIs(t, err, port.ErrGRPCInvalidArgument)

	_, err = c.GetChatState(context.Background(), "u1", "c1")
	assert.ErrorIs(t, err, port.ErrGRPCInvalidArgument)

	assert.ErrorIs(t, c.DeleteChatState(context.Background(), "u1", "c1"), port.ErrGRPCInvalidArgument)
	assert.ErrorIs(t, c.PinChatMessage(context.Background(), "c1", "m1", "s", "r"), port.ErrGRPCInvalidArgument)
	assert.ErrorIs(t, c.UnpinChatMessage(context.Background(), "c1", "m1", "s", "r"), port.ErrGRPCInvalidArgument)
	assert.ErrorIs(t, c.LockChat(context.Background(), "u1", "c1"), port.ErrGRPCInvalidArgument)
	assert.ErrorIs(t, c.UnlockChat(context.Background(), "u1", "c1"), port.ErrGRPCInvalidArgument)
}
