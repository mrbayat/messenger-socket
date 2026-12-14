package groupmessagingclient

import (
	"context"
	"errors"
	"io"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"socket-gateway-service/internal/application/port"
	"socket-gateway-service/internal/domain/groupmessaging"
	"socket-gateway-service/internal/infrastructure/config"
	pb "socket-gateway-service/internal/infrastructure/grpc/gen/group_messaging/v1"
)

type fakeSyncStream struct {
	grpc.ClientStream
	ctx       context.Context
	responses []*pb.SyncGroupsResponse
	finalErr  error
	delay     time.Duration
	idx       int
	recvCalls int
}

func (f *fakeSyncStream) Context() context.Context { return f.ctx }
func (f *fakeSyncStream) Header() (metadata.MD, error) { return nil, nil }
func (f *fakeSyncStream) Trailer() metadata.MD         { return nil }
func (f *fakeSyncStream) CloseSend() error             { return nil }
func (f *fakeSyncStream) SendMsg(any) error            { return nil }
func (f *fakeSyncStream) RecvMsg(any) error            { return nil }

func (f *fakeSyncStream) Recv() (*pb.SyncGroupsResponse, error) {
	f.recvCalls++
	if f.delay > 0 {
		select {
		case <-time.After(f.delay):
		case <-f.ctx.Done():
			return nil, f.ctx.Err()
		}
	}
	if f.idx < len(f.responses) {
		resp := f.responses[f.idx]
		f.idx++
		return resp, nil
	}
	if f.finalErr != nil {
		return nil, f.finalErr
	}
	return nil, io.EOF
}

type fakeGMSStub struct {
	pb.GroupMessagingClient
	syncFn func(ctx context.Context, in *pb.SyncGroupsRequest, opts ...grpc.CallOption) (grpc.ServerStreamingClient[pb.SyncGroupsResponse], error)
}

func (f *fakeGMSStub) SyncGroups(ctx context.Context, in *pb.SyncGroupsRequest, opts ...grpc.CallOption) (grpc.ServerStreamingClient[pb.SyncGroupsResponse], error) {
	return f.syncFn(ctx, in, opts...)
}

func TestSyncGroups_StreamsInOrderWithoutBufferingAndIgnoresUnaryTimeout(t *testing.T) {
	var events []string
	var capturedDeadline time.Time
	var hasDeadline bool

	stream := &fakeSyncStream{
		delay: 15 * time.Millisecond,
		responses: []*pb.SyncGroupsResponse{
			{Payload: &pb.SyncGroupsResponse_Started{Started: &pb.GroupSyncStarted{
				GroupId: "g1", HistoryVersion: 9, ResyncRequired: false, StartCursor: "floor-1",
			}}},
			{Payload: &pb.SyncGroupsResponse_SenderKeys{SenderKeys: &pb.GroupSenderKeys{
				GroupId: "g1",
				Keys: []*pb.SenderKeyRecord{
					{GroupId: "g1", SenderDeviceId: "d2", Epoch: 3, SenderUserId: "u2", Skdm: []byte("sk")},
				},
			}}},
			{Payload: &pb.SyncGroupsResponse_Batch{Batch: &pb.GroupSyncBatch{
				GroupId:    "g1",
				NextCursor: "cur-1",
				Items: []*pb.GroupMessageRecord{
					{MessageId: "m1", SentAtMs: 10, MessageType: 1, Ciphertext: []byte("c1")},
				},
			}}},
			{Payload: &pb.SyncGroupsResponse_Batch{Batch: &pb.GroupSyncBatch{
				GroupId:    "g1",
				NextCursor: "cur-2",
				Items: []*pb.GroupMessageRecord{
					{MessageId: "m2", SentAtMs: 20, MessageType: 3, Ciphertext: []byte("c2"), TargetMessageId: "m1"},
				},
			}}},
			{Payload: &pb.SyncGroupsResponse_GroupStatus{GroupStatus: &pb.GroupSyncStatus{
				GroupId:        "g1",
				Status:         "OK",
				HasMore:        true,
				NextCursor:     "cur-2",
				ResyncRequired: false,
				HistoryVersion: 9,
			}}},
		},
	}

	// Unary timeout is 5ms, stream takes >45ms, caller ctx deadline is 5s.
	// SyncGroups MUST honour the caller's 5s deadline, NOT the 5ms unary timeout.
	c := &Client{
		stub: &fakeGMSStub{
			syncFn: func(ctx context.Context, in *pb.SyncGroupsRequest, _ ...grpc.CallOption) (grpc.ServerStreamingClient[pb.SyncGroupsResponse], error) {
				capturedDeadline, hasDeadline = ctx.Deadline()
				stream.ctx = ctx
				assert.Equal(t, "u1", in.GetUserId())
				assert.Equal(t, "d1", in.GetDeviceId())
				require.Len(t, in.GetGroups(), 1)
				assert.Equal(t, int64(9), in.GetGroups()[0].GetHistoryVersion())
				assert.Equal(t, int32(3), in.GetGroups()[0].GetEpoch())
				return stream, nil
			},
		},
		timeout: config.GRPCServiceConfig{Timeout: 5 * time.Millisecond},
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	wantDeadline, _ := ctx.Deadline()

	err := c.SyncGroups(
		ctx,
		groupmessaging.SyncRequest{
			UserID:   "u1",
			DeviceID: "d1",
			Groups:   []groupmessaging.SyncGroupCursor{{GroupID: "g1", LastMessageID: "", HistoryVersion: 9, Epoch: 3}},
		},
		func(b groupmessaging.SyncBatch) error {
			events = append(events, "batch:"+b.NextCursor)
			return nil
		},
		func(st groupmessaging.SyncGroupStatus) error {
			events = append(events, "status:"+st.GroupID+":"+st.Status+":"+strconv.FormatInt(st.HistoryVersion, 10))
			return nil
		},
		func(s groupmessaging.SyncStarted) error {
			events = append(events, "started:"+s.GroupID+":"+s.StartCursor)
			return nil
		},
		func(k groupmessaging.SyncSenderKeys) error {
			events = append(events, "keys:"+k.GroupID+":"+strconv.Itoa(len(k.Keys)))
			return nil
		},
	)
	require.NoError(t, err)
	assert.True(t, hasDeadline)
	assert.Equal(t, wantDeadline, capturedDeadline)
	assert.Equal(t, []string{
		"started:g1:floor-1",
		"keys:g1:1",
		"batch:cur-1",
		"batch:cur-2",
		"status:g1:OK:9",
	}, events)
}

func TestSyncGroups_MapsSystemPayloadOnBatchItems(t *testing.T) {
	const payload = `{"action":"group.member_added"}`
	stream := &fakeSyncStream{
		responses: []*pb.SyncGroupsResponse{
			{Payload: &pb.SyncGroupsResponse_Batch{Batch: &pb.GroupSyncBatch{
				GroupId: "g1",
				Items: []*pb.GroupMessageRecord{
					{
						MessageId:     "m-sys",
						SentAtMs:      42,
						MessageType:   4,
						SystemPayload: payload,
					},
				},
			}}},
		},
	}
	c := &Client{
		stub: &fakeGMSStub{
			syncFn: func(ctx context.Context, _ *pb.SyncGroupsRequest, _ ...grpc.CallOption) (grpc.ServerStreamingClient[pb.SyncGroupsResponse], error) {
				stream.ctx = ctx
				return stream, nil
			},
		},
	}

	var got groupmessaging.SyncBatch
	err := c.SyncGroups(
		context.Background(),
		groupmessaging.SyncRequest{
			UserID: "u1", DeviceID: "d1",
			Groups: []groupmessaging.SyncGroupCursor{{GroupID: "g1"}},
		},
		func(b groupmessaging.SyncBatch) error {
			got = b
			return nil
		},
		nil, nil, nil,
	)
	require.NoError(t, err)
	require.Len(t, got.Items, 1)
	assert.Equal(t, int32(4), got.Items[0].MessageType)
	assert.Equal(t, payload, got.Items[0].SystemPayload)
	assert.Empty(t, got.Items[0].Ciphertext)
}

func TestSyncGroups_ClientCancelReturnsContextCanceled(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	c := &Client{
		stub: &fakeGMSStub{
			syncFn: func(ctx context.Context, _ *pb.SyncGroupsRequest, _ ...grpc.CallOption) (grpc.ServerStreamingClient[pb.SyncGroupsResponse], error) {
				return &fakeSyncStream{
					ctx:      ctx,
					finalErr: status.Error(codes.Canceled, "context canceled"),
				}, nil
			},
		},
	}

	err := c.SyncGroups(ctx, groupmessaging.SyncRequest{
		UserID: "u1", DeviceID: "d1",
		Groups: []groupmessaging.SyncGroupCursor{{GroupID: "g1"}},
	}, nil, nil, nil, nil)
	assert.ErrorIs(t, err, context.Canceled)
}

func TestSyncGroups_ServerSideCanceledWhenClientActive_MapsToInternalError(t *testing.T) {
	c := &Client{
		stub: &fakeGMSStub{
			syncFn: func(ctx context.Context, _ *pb.SyncGroupsRequest, _ ...grpc.CallOption) (grpc.ServerStreamingClient[pb.SyncGroupsResponse], error) {
				return &fakeSyncStream{
					ctx:      ctx,
					finalErr: status.Error(codes.Canceled, "server shutting down"),
				}, nil
			},
		},
	}

	err := c.SyncGroups(context.Background(), groupmessaging.SyncRequest{
		UserID: "u1", DeviceID: "d1",
		Groups: []groupmessaging.SyncGroupCursor{{GroupID: "g1"}},
	}, nil, nil, nil, nil)
	require.Error(t, err)
	assert.False(t, errors.Is(err, context.Canceled), "server-side cancel must not be treated as client disconnect")
	assert.ErrorIs(t, err, port.ErrGRPCInternal)
}

func TestSyncGroups_StatusErrorMapping(t *testing.T) {
	tests := []struct {
		name     string
		grpcErr  error
		wantPort error
	}{
		{"deadline exceeded", status.Error(codes.DeadlineExceeded, "stream timed out"), port.ErrGRPCTimeout},
		{"invalid argument", status.Error(codes.InvalidArgument, "bad cursor"), port.ErrGRPCInvalidArgument},
		{"unavailable", status.Error(codes.Unavailable, "gms down"), port.ErrGRPCUnavailable},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			c := &Client{
				stub: &fakeGMSStub{
					syncFn: func(ctx context.Context, _ *pb.SyncGroupsRequest, _ ...grpc.CallOption) (grpc.ServerStreamingClient[pb.SyncGroupsResponse], error) {
						return &fakeSyncStream{ctx: ctx, finalErr: tc.grpcErr}, nil
					},
				},
			}
			err := c.SyncGroups(context.Background(), groupmessaging.SyncRequest{
				UserID: "u1", DeviceID: "d1",
				Groups: []groupmessaging.SyncGroupCursor{{GroupID: "g1"}},
			}, nil, nil, nil, nil)
			assert.ErrorIs(t, err, tc.wantPort)
		})
	}
}

func TestSyncGroups_OnBatchErrorStopsRecvImmediately(t *testing.T) {
	stream := &fakeSyncStream{
		responses: []*pb.SyncGroupsResponse{
			{Payload: &pb.SyncGroupsResponse_Batch{Batch: &pb.GroupSyncBatch{GroupId: "g1", NextCursor: "c1"}}},
			{Payload: &pb.SyncGroupsResponse_Batch{Batch: &pb.GroupSyncBatch{GroupId: "g1", NextCursor: "c2"}}},
		},
	}
	c := &Client{
		stub: &fakeGMSStub{
			syncFn: func(ctx context.Context, _ *pb.SyncGroupsRequest, _ ...grpc.CallOption) (grpc.ServerStreamingClient[pb.SyncGroupsResponse], error) {
				stream.ctx = ctx
				return stream, nil
			},
		},
	}

	stopErr := errors.New("stop now")
	err := c.SyncGroups(
		context.Background(),
		groupmessaging.SyncRequest{
			UserID: "u1", DeviceID: "d1",
			Groups: []groupmessaging.SyncGroupCursor{{GroupID: "g1"}},
		},
		func(groupmessaging.SyncBatch) error { return stopErr },
		nil,
		nil,
		nil,
	)
	assert.ErrorIs(t, err, stopErr)
	assert.Equal(t, 1, stream.recvCalls, "must stop reading after first onBatch error")
}

func TestSyncGroups_ValidatesRequiredFields(t *testing.T) {
	c := &Client{}
	require.Error(t, c.SyncGroups(context.Background(), groupmessaging.SyncRequest{DeviceID: "d1", Groups: []groupmessaging.SyncGroupCursor{{GroupID: "g1"}}}, nil, nil, nil, nil))
	require.Error(t, c.SyncGroups(context.Background(), groupmessaging.SyncRequest{UserID: "u1", Groups: []groupmessaging.SyncGroupCursor{{GroupID: "g1"}}}, nil, nil, nil, nil))
	require.Error(t, c.SyncGroups(context.Background(), groupmessaging.SyncRequest{UserID: "u1", DeviceID: "d1"}, nil, nil, nil, nil))
}
