package groupmessagingclient

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"socket-gateway-service/internal/application/port"
	"socket-gateway-service/internal/domain/groupmessaging"
	pb "socket-gateway-service/internal/infrastructure/grpc/gen/group_messaging/v1"
)

type fakeUnaryGMSStub struct {
	pb.GroupMessagingClient
	editErr     error
	receiptsErr error
}

func (f *fakeUnaryGMSStub) EditGroupMessage(context.Context, *pb.EditGroupMessageRequest, ...grpc.CallOption) (*pb.EditGroupMessageResponse, error) {
	return nil, f.editErr
}

func (f *fakeUnaryGMSStub) GetGroupMessageReceipts(context.Context, *pb.GetGroupMessageReceiptsRequest, ...grpc.CallOption) (*pb.GetGroupMessageReceiptsResponse, error) {
	return nil, f.receiptsErr
}

func TestMapRPCError_DistinguishesGroupNotFoundFromMessageNotFound(t *testing.T) {
	groupCases := []string{
		"GROUP_NOT_FOUND",
		"group_not_found: deleted",
		"group not found",
		"NOT_GROUP_MEMBER",
		"caller is not a group member",
		"NOT_ACTIVE_MEMBER",
	}
	for _, msg := range groupCases {
		t.Run("group miss/"+msg, func(t *testing.T) {
			err := mapRPCError(status.Error(codes.NotFound, msg))
			assert.ErrorIs(t, err, groupmessaging.ErrGroupNotFound)
			assert.ErrorIs(t, err, port.ErrGRPCNotFound)
		})
	}

	msgCases := []string{
		"MESSAGE_NOT_FOUND",
		"RECEIPT_SUMMARY_NOT_FOUND",
		"message not found",
	}
	for _, msg := range msgCases {
		t.Run("message miss/"+msg, func(t *testing.T) {
			err := mapRPCError(status.Error(codes.NotFound, msg))
			assert.ErrorIs(t, err, port.ErrGRPCNotFound)
			assert.NotErrorIs(t, err, groupmessaging.ErrGroupNotFound)
		})
	}
}

func TestEditGroupMessage_And_GetGroupMessageReceipts_NotFoundMapping(t *testing.T) {
	t.Run("EditGroupMessage GROUP_NOT_FOUND wraps ErrGroupNotFound", func(t *testing.T) {
		c := &Client{stub: &fakeUnaryGMSStub{editErr: status.Error(codes.NotFound, "GROUP_NOT_FOUND")}}
		_, err := c.EditGroupMessage(context.Background(), groupmessaging.EditRequest{
			GroupID: "g1", TargetMessageID: "m1", ClientMessageID: "c1", SenderUserID: "u1", SenderDeviceID: "d1",
		})
		require.Error(t, err)
		assert.ErrorIs(t, err, groupmessaging.ErrGroupNotFound)
		assert.ErrorIs(t, err, port.ErrGRPCNotFound)
	})

	t.Run("EditGroupMessage MESSAGE_NOT_FOUND maps only to ErrGRPCNotFound", func(t *testing.T) {
		c := &Client{stub: &fakeUnaryGMSStub{editErr: status.Error(codes.NotFound, "MESSAGE_NOT_FOUND")}}
		_, err := c.EditGroupMessage(context.Background(), groupmessaging.EditRequest{
			GroupID: "g1", TargetMessageID: "m1", ClientMessageID: "c1", SenderUserID: "u1", SenderDeviceID: "d1",
		})
		require.Error(t, err)
		assert.ErrorIs(t, err, port.ErrGRPCNotFound)
		assert.NotErrorIs(t, err, groupmessaging.ErrGroupNotFound)
	})

	t.Run("GetGroupMessageReceipts GROUP_NOT_FOUND wraps ErrGroupNotFound", func(t *testing.T) {
		c := &Client{stub: &fakeUnaryGMSStub{receiptsErr: status.Error(codes.NotFound, "GROUP_NOT_FOUND")}}
		_, err := c.GetGroupMessageReceipts(context.Background(), groupmessaging.ReceiptsRequest{
			GroupID: "g1", MessageID: "m1", UserID: "u1", DeviceID: "d1",
		})
		require.Error(t, err)
		assert.ErrorIs(t, err, groupmessaging.ErrGroupNotFound)
		assert.ErrorIs(t, err, port.ErrGRPCNotFound)
	})

	t.Run("GetGroupMessageReceipts RECEIPT_SUMMARY_NOT_FOUND maps only to ErrGRPCNotFound", func(t *testing.T) {
		c := &Client{stub: &fakeUnaryGMSStub{receiptsErr: status.Error(codes.NotFound, "RECEIPT_SUMMARY_NOT_FOUND")}}
		_, err := c.GetGroupMessageReceipts(context.Background(), groupmessaging.ReceiptsRequest{
			GroupID: "g1", MessageID: "m1", UserID: "u1", DeviceID: "d1",
		})
		require.Error(t, err)
		assert.ErrorIs(t, err, port.ErrGRPCNotFound)
		assert.NotErrorIs(t, err, groupmessaging.ErrGroupNotFound)
	})
}
