package getgroupmessageinfo_test

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"socket-gateway-service/internal/application/port"
	"socket-gateway-service/internal/application/usecase/getgroupmessageinfo"
	"socket-gateway-service/internal/domain/groupmessaging"
)

type stubGMS struct {
	port.GroupMessagingClient
	resp groupmessaging.ReceiptsResponse
	err  error
}

func (s *stubGMS) GetGroupMessageReceipts(context.Context, groupmessaging.ReceiptsRequest) (groupmessaging.ReceiptsResponse, error) {
	return s.resp, s.err
}

func (*stubGMS) SyncSenderReceiptStatuses(context.Context, groupmessaging.SyncSenderReceiptsRequest) (groupmessaging.SyncSenderReceiptsResponse, error) {
	return groupmessaging.SyncSenderReceiptsResponse{}, nil
}

func TestExecute_NotFoundSubcasesAndErrorMapping(t *testing.T) {
	t.Run("ErrGroupNotFound wrapping ErrGRPCNotFound maps to NotFound (group:notfound)", func(t *testing.T) {
		errIn := fmt.Errorf("%w: %w", groupmessaging.ErrGroupNotFound, port.ErrGRPCNotFound)
		res, err := getgroupmessageinfo.NewService(&stubGMS{err: errIn}).Execute(context.Background(), getgroupmessageinfo.Command{})
		require.NoError(t, err)
		assert.True(t, res.NotFound)
		assert.False(t, res.MessageMiss)
		assert.False(t, res.AccessDenied)
	})

	t.Run("ErrGRPCNotFound (receipt/message missing) maps to MessageMiss (group:message:notfound)", func(t *testing.T) {
		res, err := getgroupmessageinfo.NewService(&stubGMS{err: port.ErrGRPCNotFound}).Execute(context.Background(), getgroupmessageinfo.Command{})
		require.NoError(t, err)
		assert.True(t, res.MessageMiss)
		assert.False(t, res.NotFound)
		assert.False(t, res.AccessDenied)
	})

	t.Run("ErrGRPCFailedPrecondition fallback maps to NotFound", func(t *testing.T) {
		res, err := getgroupmessageinfo.NewService(&stubGMS{err: port.ErrGRPCFailedPrecondition}).Execute(context.Background(), getgroupmessageinfo.Command{})
		require.NoError(t, err)
		assert.True(t, res.NotFound)
		assert.False(t, res.MessageMiss)
	})

	t.Run("ErrGRPCPermissionDenied maps to AccessDenied", func(t *testing.T) {
		res, err := getgroupmessageinfo.NewService(&stubGMS{err: port.ErrGRPCPermissionDenied}).Execute(context.Background(), getgroupmessageinfo.Command{})
		require.NoError(t, err)
		assert.True(t, res.AccessDenied)
		assert.False(t, res.NotFound)
		assert.False(t, res.MessageMiss)
	})

	t.Run("unknown error propagates", func(t *testing.T) {
		want := errors.New("boom")
		_, err := getgroupmessageinfo.NewService(&stubGMS{err: want}).Execute(context.Background(), getgroupmessageinfo.Command{})
		assert.ErrorIs(t, err, want)
	})
}
