package devicesyncclient

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"

	"socket-gateway-service/internal/domain/devicesync"
	"socket-gateway-service/internal/infrastructure/config"
	pb "socket-gateway-service/internal/infrastructure/grpc/gen/device_sync/v1"
)

type fakeStub struct {
	pb.DeviceSyncServiceClient
	requestBootstrap  func(context.Context, *pb.RequestBootstrapRequest) (*pb.RequestBootstrapResponse, error)
	acceptBootstrap   func(context.Context, *pb.AcceptBootstrapRequest) (*pb.AcceptBootstrapResponse, error)
	appendBatch       func(context.Context, *pb.AppendBatchRequest) (*pb.AppendBatchResponse, error)
	getConversations  func(context.Context, *pb.GetConversationsRequest) (*pb.GetConversationsResponse, error)
	completeBootstrap func(context.Context, *pb.CompleteBootstrapRequest) (*pb.CompleteBootstrapResponse, error)
	getSessionInfo    func(context.Context, *pb.GetSessionInfoRequest) (*pb.GetSessionInfoResponse, error)
}

func (f *fakeStub) RequestBootstrap(ctx context.Context, r *pb.RequestBootstrapRequest, _ ...grpc.CallOption) (*pb.RequestBootstrapResponse, error) {
	return f.requestBootstrap(ctx, r)
}

func (f *fakeStub) AcceptBootstrap(ctx context.Context, r *pb.AcceptBootstrapRequest, _ ...grpc.CallOption) (*pb.AcceptBootstrapResponse, error) {
	return f.acceptBootstrap(ctx, r)
}

func (f *fakeStub) AppendBatch(ctx context.Context, r *pb.AppendBatchRequest, _ ...grpc.CallOption) (*pb.AppendBatchResponse, error) {
	return f.appendBatch(ctx, r)
}

func (f *fakeStub) GetConversations(ctx context.Context, r *pb.GetConversationsRequest, _ ...grpc.CallOption) (*pb.GetConversationsResponse, error) {
	return f.getConversations(ctx, r)
}

func (f *fakeStub) CompleteBootstrap(ctx context.Context, r *pb.CompleteBootstrapRequest, _ ...grpc.CallOption) (*pb.CompleteBootstrapResponse, error) {
	return f.completeBootstrap(ctx, r)
}

func (f *fakeStub) GetSessionInfo(ctx context.Context, r *pb.GetSessionInfoRequest, _ ...grpc.CallOption) (*pb.GetSessionInfoResponse, error) {
	return f.getSessionInfo(ctx, r)
}

func newClient(stub *fakeStub) *Client {
	return &Client{stub: stub, timeout: config.GRPCServiceConfig{Timeout: time.Second}}
}

func fullSession() *pb.BootstrapSession {
	return &pb.BootstrapSession{
		SessionId: "s1", DeviceId: "d1", UserId: "u1", PrimaryDeviceId: "p1",
		Status: "in_progress", PrimaryStatus: "online",
		NextBatchIndex: 1, ChatsCount: 2, TotalBatches: 3, ChatsBatchSize: 4, LastDeliveredBatch: 5,
		CreatedAtMs: 6, UpdatedAtMs: 7,
	}
}

func wantSession() devicesync.Session {
	return devicesync.Session{
		SessionID: "s1", DeviceID: "d1", UserID: "u1", PrimaryDeviceID: "p1",
		Status: "in_progress", PrimaryStatus: "online",
		NextBatchIndex: 1, ChatsCount: 2, TotalBatches: 3, ChatsBatchSize: 4, LastDeliveredBatch: 5,
		CreatedAtMs: 6, UpdatedAtMs: 7,
	}
}

func TestRequestBootstrap_MapsRequestAndResponse(t *testing.T) {
	c := newClient(&fakeStub{requestBootstrap: func(_ context.Context, r *pb.RequestBootstrapRequest) (*pb.RequestBootstrapResponse, error) {
		assert.Equal(t, "u1", r.GetUserId())
		assert.Equal(t, "d1", r.GetDeviceId())
		assert.True(t, r.GetIsMobile())
		return &pb.RequestBootstrapResponse{
			Session:                 fullSession(),
			BootstrapTimeoutSeconds: 90,
			Scope:                   &pb.BootstrapScope{Mode: "last_n", LastMessageCount: 20},
			TimestampMs:             99,
		}, nil
	}})
	got, err := c.RequestBootstrap(context.Background(), devicesync.RequestBootstrapRequest{UserID: "u1", DeviceID: "d1", IsMobile: true})
	require.NoError(t, err)
	assert.Equal(t, devicesync.RequestBootstrapResponse{
		Session:                 wantSession(),
		BootstrapTimeoutSeconds: 90,
		Scope:                   devicesync.Scope{Mode: "last_n", LastMessageCount: 20},
		TimestampMs:             99,
	}, got)
}

func TestAcceptBootstrap_MapsRequestAndResponse(t *testing.T) {
	c := newClient(&fakeStub{acceptBootstrap: func(_ context.Context, r *pb.AcceptBootstrapRequest) (*pb.AcceptBootstrapResponse, error) {
		assert.Equal(t, "s1", r.GetSessionId())
		assert.Equal(t, "t1", r.GetTargetDeviceId())
		assert.Equal(t, "c1", r.GetCallerDeviceId())
		assert.EqualValues(t, 12, r.GetChatsCount())
		return &pb.AcceptBootstrapResponse{
			Session:                  fullSession(),
			Scope:                    &pb.BootstrapScope{Mode: "m", LastMessageCount: 3},
			EstimatedDurationSeconds: 12.5,
		}, nil
	}})
	got, err := c.AcceptBootstrap(context.Background(), devicesync.AcceptBootstrapRequest{
		SessionID: "s1", TargetDeviceID: "t1", CallerDeviceID: "c1", ChatsCount: 12,
	})
	require.NoError(t, err)
	assert.Equal(t, wantSession(), got.Session)
	assert.Equal(t, devicesync.Scope{Mode: "m", LastMessageCount: 3}, got.Scope)
	assert.Equal(t, 12.5, got.EstimatedDurationSeconds)
}

func TestAppendBatch_MapsAllOutcomes(t *testing.T) {
	cases := map[pb.BatchOutcome]devicesync.BatchOutcome{
		pb.BatchOutcome_BATCH_OUTCOME_UNSPECIFIED: devicesync.BatchOutcomeUnspecified,
		pb.BatchOutcome_BATCH_OUTCOME_APPLIED:     devicesync.BatchOutcomeApplied,
		pb.BatchOutcome_BATCH_OUTCOME_DUPLICATE:   devicesync.BatchOutcomeDuplicate,
	}
	for in, want := range cases {
		t.Run(in.String(), func(t *testing.T) {
			c := newClient(&fakeStub{appendBatch: func(_ context.Context, r *pb.AppendBatchRequest) (*pb.AppendBatchResponse, error) {
				assert.EqualValues(t, 2, r.GetBatchIndex())
				assert.Equal(t, []byte("conv"), r.GetConversations())
				assert.Equal(t, []byte("state"), r.GetClientState())
				return &pb.AppendBatchResponse{Session: fullSession(), Outcome: in, BatchIndex: 2, IsLastBatch: true}, nil
			}})
			got, err := c.AppendBatch(context.Background(), devicesync.AppendBatchRequest{
				SessionID: "s1", TargetDeviceID: "t1", CallerDeviceID: "c1", BatchIndex: 2,
				Conversations: []byte("conv"), ClientState: []byte("state"),
			})
			require.NoError(t, err)
			assert.Equal(t, want, got.Outcome)
			assert.EqualValues(t, 2, got.BatchIndex)
			assert.True(t, got.IsLastBatch)
			assert.Equal(t, wantSession(), got.Session)
		})
	}
}

func TestGetConversations_MapsRequestAndResponse(t *testing.T) {
	c := newClient(&fakeStub{getConversations: func(_ context.Context, r *pb.GetConversationsRequest) (*pb.GetConversationsResponse, error) {
		assert.Equal(t, "u1", r.GetCallerUserId())
		assert.Equal(t, "d1", r.GetCallerDeviceId())
		assert.EqualValues(t, 4, r.GetBatchIndex())
		assert.False(t, r.GetIsMobile())
		return &pb.GetConversationsResponse{SessionId: "s1", BatchIndex: 4, Conversations: []byte("c"), ClientState: []byte("k")}, nil
	}})
	got, err := c.GetConversations(context.Background(), devicesync.GetConversationsRequest{
		SessionID: "s1", CallerUserID: "u1", CallerDeviceID: "d1", BatchIndex: 4,
	})
	require.NoError(t, err)
	assert.Equal(t, devicesync.GetConversationsResponse{
		SessionID: "s1", BatchIndex: 4, Conversations: []byte("c"), ClientState: []byte("k"),
	}, got)
}

func TestCompleteBootstrap_MapsRequestAndResponse(t *testing.T) {
	c := newClient(&fakeStub{completeBootstrap: func(_ context.Context, r *pb.CompleteBootstrapRequest) (*pb.CompleteBootstrapResponse, error) {
		assert.True(t, r.GetIsMobile())
		return &pb.CompleteBootstrapResponse{Session: fullSession(), AlreadyCompleted: true}, nil
	}})
	got, err := c.CompleteBootstrap(context.Background(), devicesync.CompleteBootstrapRequest{
		SessionID: "s1", CallerUserID: "u1", CallerDeviceID: "d1", IsMobile: true,
	})
	require.NoError(t, err)
	assert.True(t, got.AlreadyCompleted)
	assert.Equal(t, wantSession(), got.Session)
}

func TestGetSessionInfo_MapsRequestAndResponse(t *testing.T) {
	c := newClient(&fakeStub{getSessionInfo: func(_ context.Context, r *pb.GetSessionInfoRequest) (*pb.GetSessionInfoResponse, error) {
		assert.Equal(t, "d1", r.GetDeviceId())
		assert.Equal(t, "u1", r.GetCallerUserId())
		assert.Equal(t, "c1", r.GetCallerDeviceId())
		return &pb.GetSessionInfoResponse{Session: fullSession()}, nil
	}})
	got, err := c.GetSessionInfo(context.Background(), devicesync.GetSessionInfoRequest{
		DeviceID: "d1", CallerUserID: "u1", CallerDeviceID: "c1",
	})
	require.NoError(t, err)
	assert.Equal(t, wantSession(), got.Session)
}

func TestNilSessionAndScopeMapToZeroValues(t *testing.T) {
	c := newClient(&fakeStub{requestBootstrap: func(context.Context, *pb.RequestBootstrapRequest) (*pb.RequestBootstrapResponse, error) {
		return &pb.RequestBootstrapResponse{}, nil
	}})
	got, err := c.RequestBootstrap(context.Background(), devicesync.RequestBootstrapRequest{UserID: "u", DeviceID: "d"})
	require.NoError(t, err)
	assert.Equal(t, devicesync.RequestBootstrapResponse{}, got)
}

func TestAppendBatch_CopiesRequestBytes(t *testing.T) {
	conv := []byte("abc")
	c := newClient(&fakeStub{appendBatch: func(_ context.Context, r *pb.AppendBatchRequest) (*pb.AppendBatchResponse, error) {
		conv[0] = 'X'
		assert.Equal(t, []byte("abc"), r.GetConversations())
		assert.Nil(t, r.GetClientState())
		return &pb.AppendBatchResponse{}, nil
	}})
	_, err := c.AppendBatch(context.Background(), devicesync.AppendBatchRequest{
		SessionID: "s", TargetDeviceID: "t", CallerDeviceID: "c", Conversations: conv,
	})
	require.NoError(t, err)
}

func TestGetConversations_CopiesResponseBytesAndKeepsNilness(t *testing.T) {
	src := []byte("abc")
	c := newClient(&fakeStub{getConversations: func(context.Context, *pb.GetConversationsRequest) (*pb.GetConversationsResponse, error) {
		return &pb.GetConversationsResponse{Conversations: src, ClientState: nil}, nil
	}})
	got, err := c.GetConversations(context.Background(), devicesync.GetConversationsRequest{
		SessionID: "s", CallerUserID: "u", CallerDeviceID: "d",
	})
	require.NoError(t, err)
	src[0] = 'X'
	assert.Equal(t, []byte("abc"), got.Conversations)
	assert.Nil(t, got.ClientState)
}

func TestCopyBytes_NilVersusEmpty(t *testing.T) {
	assert.Nil(t, copyBytes(nil))
	empty := copyBytes([]byte{})
	assert.NotNil(t, empty)
	assert.Empty(t, empty)
}

func TestWithTimeout_AppliesDefaultAndHonoursCallerDeadline(t *testing.T) {
	c := newClient(&fakeStub{})
	ctx, cancel := c.withTimeout(context.Background())
	defer cancel()
	dl, ok := ctx.Deadline()
	require.True(t, ok)
	assert.WithinDuration(t, time.Now().Add(time.Second), dl, 500*time.Millisecond)

	callerCtx, callerCancel := context.WithTimeout(context.Background(), time.Hour)
	defer callerCancel()
	want, _ := callerCtx.Deadline()
	got, cancel2 := c.withTimeout(callerCtx)
	defer cancel2()
	gotDl, _ := got.Deadline()
	assert.Equal(t, want, gotDl)
}

func TestRequiredIdentityGuards(t *testing.T) {
	c := newClient(&fakeStub{})
	ctx := context.Background()
	ok := "x"

	_, err := c.RequestBootstrap(ctx, devicesync.RequestBootstrapRequest{DeviceID: ok})
	assert.EqualError(t, err, "RequestBootstrap: UserID is required")
	_, err = c.RequestBootstrap(ctx, devicesync.RequestBootstrapRequest{UserID: ok})
	assert.EqualError(t, err, "RequestBootstrap: DeviceID is required")

	_, err = c.AcceptBootstrap(ctx, devicesync.AcceptBootstrapRequest{CallerDeviceID: ok})
	assert.EqualError(t, err, "AcceptBootstrap: TargetDeviceID is required")
	_, err = c.AcceptBootstrap(ctx, devicesync.AcceptBootstrapRequest{TargetDeviceID: ok})
	assert.EqualError(t, err, "AcceptBootstrap: CallerDeviceID is required")

	_, err = c.AppendBatch(ctx, devicesync.AppendBatchRequest{CallerDeviceID: ok})
	assert.EqualError(t, err, "AppendBatch: TargetDeviceID is required")
	_, err = c.AppendBatch(ctx, devicesync.AppendBatchRequest{TargetDeviceID: ok})
	assert.EqualError(t, err, "AppendBatch: CallerDeviceID is required")

	_, err = c.GetConversations(ctx, devicesync.GetConversationsRequest{CallerDeviceID: ok})
	assert.EqualError(t, err, "GetConversations: CallerUserID is required")
	_, err = c.GetConversations(ctx, devicesync.GetConversationsRequest{CallerUserID: ok})
	assert.EqualError(t, err, "GetConversations: CallerDeviceID is required")

	_, err = c.CompleteBootstrap(ctx, devicesync.CompleteBootstrapRequest{CallerDeviceID: ok})
	assert.EqualError(t, err, "CompleteBootstrap: CallerUserID is required")
	_, err = c.CompleteBootstrap(ctx, devicesync.CompleteBootstrapRequest{CallerUserID: ok})
	assert.EqualError(t, err, "CompleteBootstrap: CallerDeviceID is required")

	_, err = c.AcceptBootstrap(ctx, devicesync.AcceptBootstrapRequest{TargetDeviceID: ok, CallerDeviceID: ok})
	assert.EqualError(t, err, "AcceptBootstrap: SessionID is required")
	_, err = c.AppendBatch(ctx, devicesync.AppendBatchRequest{TargetDeviceID: ok, CallerDeviceID: ok})
	assert.EqualError(t, err, "AppendBatch: SessionID is required")
	_, err = c.GetConversations(ctx, devicesync.GetConversationsRequest{CallerUserID: ok, CallerDeviceID: ok})
	assert.EqualError(t, err, "GetConversations: SessionID is required")
	_, err = c.CompleteBootstrap(ctx, devicesync.CompleteBootstrapRequest{CallerUserID: ok, CallerDeviceID: ok})
	assert.EqualError(t, err, "CompleteBootstrap: SessionID is required")

	_, err = c.GetSessionInfo(ctx, devicesync.GetSessionInfoRequest{CallerUserID: ok, CallerDeviceID: ok})
	assert.EqualError(t, err, "GetSessionInfo: DeviceID is required")
	_, err = c.GetSessionInfo(ctx, devicesync.GetSessionInfoRequest{DeviceID: ok, CallerDeviceID: ok})
	assert.EqualError(t, err, "GetSessionInfo: CallerUserID is required")
	_, err = c.GetSessionInfo(ctx, devicesync.GetSessionInfoRequest{DeviceID: ok, CallerUserID: ok})
	assert.EqualError(t, err, "GetSessionInfo: CallerDeviceID is required")
}
