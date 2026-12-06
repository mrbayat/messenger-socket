package syncsenderreceipts_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"socket-gateway-service/internal/application/port"
	"socket-gateway-service/internal/application/usecase/syncsenderreceipts"
	"socket-gateway-service/internal/domain/groupmessaging"
)

type stubGMS struct {
	port.GroupMessagingClient
	lastReq groupmessaging.SyncSenderReceiptsRequest
	resp    groupmessaging.SyncSenderReceiptsResponse
	err     error
}

func (s *stubGMS) SyncSenderReceiptStatuses(_ context.Context, req groupmessaging.SyncSenderReceiptsRequest) (groupmessaging.SyncSenderReceiptsResponse, error) {
	s.lastReq = req
	return s.resp, s.err
}

func TestExecute_PassesSessionIdentityAndZeroCursor(t *testing.T) {
	gms := &stubGMS{resp: groupmessaging.SyncSenderReceiptsResponse{
		Items: []groupmessaging.SenderReceiptStatusItem{{
			GroupID: "g1", MessageID: "m1", Status: 1, ExpectedRecipientCount: 2, UpdatedAtMs: 99,
		}},
		NextCursors: []groupmessaging.ReceiptSyncCursor{{GroupID: "g1", UpdatedAfterMs: 99}},
		HasMore:     false,
	}}
	svc := syncsenderreceipts.NewService(gms)

	got, err := svc.Execute(context.Background(), syncsenderreceipts.Command{
		UserID: "u1",
		Groups: []groupmessaging.ReceiptSyncCursor{{GroupID: "g1", UpdatedAfterMs: 0}},
	})
	require.NoError(t, err)
	assert.Equal(t, "u1", gms.lastReq.UserID)
	assert.Equal(t, int64(0), gms.lastReq.Groups[0].UpdatedAfterMs)
	require.Len(t, got.Items, 1)
	assert.Equal(t, "m1", got.Items[0].MessageID)
}

func TestExecute_PropagatesInvalidArgument(t *testing.T) {
	gms := &stubGMS{err: port.ErrGRPCInvalidArgument}
	_, err := syncsenderreceipts.NewService(gms).Execute(context.Background(), syncsenderreceipts.Command{
		UserID: "u1",
		Groups: []groupmessaging.ReceiptSyncCursor{{GroupID: "g1"}},
	})
	require.Error(t, err)
	assert.ErrorIs(t, err, port.ErrGRPCInvalidArgument)
}

func TestExecute_NilSlicesNormalized(t *testing.T) {
	gms := &stubGMS{resp: groupmessaging.SyncSenderReceiptsResponse{}}
	got, err := syncsenderreceipts.NewService(gms).Execute(context.Background(), syncsenderreceipts.Command{
		UserID: "u1",
		Groups: []groupmessaging.ReceiptSyncCursor{{GroupID: "g1"}},
	})
	require.NoError(t, err)
	assert.NotNil(t, got.Items)
	assert.NotNil(t, got.NextCursors)
}
