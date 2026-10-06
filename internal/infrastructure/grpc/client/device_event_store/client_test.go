package deviceeventstore

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"socket-gateway-service/internal/application/port"
	domain "socket-gateway-service/internal/domain/deviceeventstore"
	"socket-gateway-service/internal/infrastructure/config"
	pb "socket-gateway-service/internal/infrastructure/grpc/gen/device_event_store/v1"
)

type fakeStub struct {
	gotAppend   *pb.AppendBatchRequest
	appendResp  *pb.AppendBatchResponse
	appendErr   error
	hadDeadline bool
}

func (f *fakeStub) LoadBatch(context.Context, *pb.LoadBatchRequest, ...grpc.CallOption) (*pb.LoadBatchResponse, error) {
	return nil, errors.New("not used")
}

func (f *fakeStub) AppendBatch(ctx context.Context, in *pb.AppendBatchRequest, _ ...grpc.CallOption) (*pb.AppendBatchResponse, error) {
	f.gotAppend = in
	_, f.hadDeadline = ctx.Deadline()
	return f.appendResp, f.appendErr
}

func newTestClient(stub pb.DeviceEventStoreServiceClient) *Client {
	return &Client{stub: stub, timeout: config.GRPCServiceConfig{Timeout: time.Second}}
}

func TestAppendBatch_MapsRequestAndResponseInOrder(t *testing.T) {
	stub := &fakeStub{appendResp: &pb.AppendBatchResponse{Events: []*pb.AppendedEvent{
		{DeviceId: "d1", DeviceSeq: 7},
		{DeviceId: "d2", DeviceSeq: 3},
	}}}
	c := newTestClient(stub)

	got, err := c.AppendBatch(context.Background(), []domain.AppendEntry{
		{DeviceID: "d1", UserID: "u1", EventType: "DIRECT_MESSAGE_DELIVERED", Payload: []byte(`{"a":1}`), IdempotencyKey: "k1"},
		{DeviceID: "d2", UserID: "u2", EventType: "DIRECT_MESSAGE_SYNC", Payload: []byte(`{"b":2}`)},
	})
	require.NoError(t, err)

	require.Len(t, stub.gotAppend.GetEntries(), 2)
	e0 := stub.gotAppend.GetEntries()[0]
	assert.Equal(t, "d1", e0.GetDeviceId())
	assert.Equal(t, "u1", e0.GetUserId())
	assert.Equal(t, "DIRECT_MESSAGE_DELIVERED", e0.GetEventType())
	assert.Equal(t, []byte(`{"a":1}`), e0.GetPayload())
	assert.Equal(t, "k1", e0.GetIdempotencyKey())
	assert.Empty(t, stub.gotAppend.GetEntries()[1].GetIdempotencyKey(), "idempotency key stays optional")
	assert.True(t, stub.hadDeadline, "default timeout applied when caller has no deadline")

	assert.Equal(t, []domain.AppendedEvent{
		{DeviceID: "d1", DeviceSeq: 7},
		{DeviceID: "d2", DeviceSeq: 3},
	}, got)
}

func TestAppendBatch_GRPCError_IsMappedToPortSentinel(t *testing.T) {
	stub := &fakeStub{appendErr: status.Error(codes.Unavailable, "store down")}
	c := newTestClient(stub)

	got, err := c.AppendBatch(context.Background(), []domain.AppendEntry{{DeviceID: "d1"}})
	require.Error(t, err)
	assert.Nil(t, got)
	assert.ErrorIs(t, err, port.ErrGRPCUnavailable)
	_, isStatus := status.FromError(err)
	assert.False(t, isStatus, "raw gRPC status must not leak to the application layer")
}
