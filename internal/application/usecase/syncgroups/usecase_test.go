package syncgroups_test

import (
	"context"
	"encoding/base64"
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"socket-gateway-service/internal/application/port"
	"socket-gateway-service/internal/application/usecase/syncgroups"
	"socket-gateway-service/internal/domain/groupmessaging"
)

type stubGMS struct {
	fn func(
		ctx context.Context,
		req groupmessaging.SyncRequest,
		onBatch func(groupmessaging.SyncBatch) error,
		onStatus func(groupmessaging.SyncGroupStatus) error,
		onStarted func(groupmessaging.SyncStarted) error,
		onSenderKeys func(groupmessaging.SyncSenderKeys) error,
	) error
}

func (s *stubGMS) SyncGroups(
	ctx context.Context,
	req groupmessaging.SyncRequest,
	onBatch func(groupmessaging.SyncBatch) error,
	onStatus func(groupmessaging.SyncGroupStatus) error,
	onStarted func(groupmessaging.SyncStarted) error,
	onSenderKeys func(groupmessaging.SyncSenderKeys) error,
) error {
	return s.fn(ctx, req, onBatch, onStatus, onStarted, onSenderKeys)
}

func (*stubGMS) SendGroupMessage(context.Context, groupmessaging.SendRequest) (groupmessaging.SendResponse, error) {
	return groupmessaging.SendResponse{}, errors.New("unused")
}
func (*stubGMS) GetSenderKeys(context.Context, groupmessaging.GetSenderKeysRequest) (groupmessaging.GetSenderKeysResponse, error) {
	return groupmessaging.GetSenderKeysResponse{}, errors.New("unused")
}
func (*stubGMS) GetGroupFence(context.Context, string, string, string) (groupmessaging.RosterFence, error) {
	return groupmessaging.RosterFence{}, errors.New("unused")
}
func (*stubGMS) PutSenderKeys(context.Context, groupmessaging.PutSenderKeysRequest) (groupmessaging.PutSenderKeysResponse, error) {
	return groupmessaging.PutSenderKeysResponse{}, errors.New("unused")
}
func (*stubGMS) DeleteGroupMessage(context.Context, groupmessaging.DeleteRequest) (groupmessaging.DeleteResponse, error) {
	return groupmessaging.DeleteResponse{}, errors.New("unused")
}
func (*stubGMS) HideGroupMessages(context.Context, groupmessaging.HideRequest) (groupmessaging.HideResponse, error) {
	return groupmessaging.HideResponse{}, errors.New("unused")
}
func (*stubGMS) ClearGroupMessages(context.Context, groupmessaging.ClearRequest) (groupmessaging.ClearResponse, error) {
	return groupmessaging.ClearResponse{}, errors.New("unused")
}
func (*stubGMS) EditGroupMessage(context.Context, groupmessaging.EditRequest) (groupmessaging.EditResponse, error) {
	return groupmessaging.EditResponse{}, errors.New("unused")
}
func (*stubGMS) GetGroupDevices(context.Context, string, string, string) (groupmessaging.GetGroupDevicesResult, error) {
	return groupmessaging.GetGroupDevicesResult{}, errors.New("unused")
}
func (*stubGMS) AckGroupMessageDelivered(context.Context, groupmessaging.AckDeliveredRequest) (groupmessaging.AckDeliveredResponse, error) {
	return groupmessaging.AckDeliveredResponse{}, errors.New("unused")
}
func (*stubGMS) AckGroupMessageRead(context.Context, groupmessaging.AckReadRequest) (groupmessaging.AckReadResponse, error) {
	return groupmessaging.AckReadResponse{}, errors.New("unused")
}
func (*stubGMS) GetGroupMessageReceipts(context.Context, groupmessaging.ReceiptsRequest) (groupmessaging.ReceiptsResponse, error) {
	return groupmessaging.ReceiptsResponse{}, errors.New("unused")
}
func (*stubGMS) SyncSenderReceiptStatuses(context.Context, groupmessaging.SyncSenderReceiptsRequest) (groupmessaging.SyncSenderReceiptsResponse, error) {
	return groupmessaging.SyncSenderReceiptsResponse{}, errors.New("unused")
}

type recordEmitter struct {
	started           []groupmessaging.SyncStartedData
	senderKeys        []groupmessaging.SyncSenderKeysData
	batches           []groupmessaging.SyncBatchData
	done              []groupmessaging.SyncDoneData
	errs              []groupmessaging.SyncErrorData
	found             bool
	batchErr          error
	dropAfter         int
	dropOnStarted     bool
	dropOnSenderKeys  bool
}

func (e *recordEmitter) EmitStarted(_ context.Context, data groupmessaging.SyncStartedData) (bool, error) {
	e.started = append(e.started, data)
	if e.dropOnStarted {
		return false, nil
	}
	return e.found, nil
}

func (e *recordEmitter) EmitSenderKeys(_ context.Context, data groupmessaging.SyncSenderKeysData) (bool, error) {
	e.senderKeys = append(e.senderKeys, data)
	if e.dropOnSenderKeys {
		return false, nil
	}
	return e.found, nil
}

func (e *recordEmitter) EmitBatch(_ context.Context, data groupmessaging.SyncBatchData) (bool, error) {
	e.batches = append(e.batches, data)
	if e.batchErr != nil {
		return false, e.batchErr
	}
	if e.dropAfter > 0 && len(e.batches) >= e.dropAfter {
		return false, nil
	}
	return e.found, nil
}

func (e *recordEmitter) EmitDone(_ context.Context, data groupmessaging.SyncDoneData) error {
	e.done = append(e.done, data)
	return nil
}

func (e *recordEmitter) EmitError(_ context.Context, data groupmessaging.SyncErrorData) error {
	e.errs = append(e.errs, data)
	return nil
}

func TestExecute_StreamsBatchesImmediatelyAndAggregatesMultipleStatuses(t *testing.T) {
	em := &recordEmitter{found: true}
	gms := &stubGMS{
		fn: func(
			_ context.Context,
			req groupmessaging.SyncRequest,
			onBatch func(groupmessaging.SyncBatch) error,
			onStatus func(groupmessaging.SyncGroupStatus) error,
			onStarted func(groupmessaging.SyncStarted) error,
			onSenderKeys func(groupmessaging.SyncSenderKeys) error,
		) error {
			assert.Equal(t, "u1", req.UserID)
			assert.Equal(t, "d1", req.DeviceID)
			require.Len(t, req.Groups, 3)
			assert.Equal(t, int64(7), req.Groups[0].HistoryVersion)
			assert.Equal(t, int32(2), req.Groups[0].Epoch)

			require.NoError(t, onStarted(groupmessaging.SyncStarted{
				GroupID: "g1", HistoryVersion: 7, ResyncRequired: false, StartCursor: "floor-1",
			}))
			require.Len(t, em.started, 1)

			require.NoError(t, onSenderKeys(groupmessaging.SyncSenderKeys{
				GroupID: "g1",
				Keys: []groupmessaging.SenderKeyRecord{
					{GroupID: "g1", SenderDeviceID: "d2", Epoch: 2, SenderUserID: "u2", SKDM: []byte("sk")},
				},
			}))
			require.Len(t, em.senderKeys, 1)

			require.NoError(t, onBatch(groupmessaging.SyncBatch{
				GroupID:    "g1",
				NextCursor: "cur-1",
				Items: []groupmessaging.SyncMessageItem{
					{MessageID: "m1", SentAtMs: 100, MessageType: 1, Ciphertext: []byte("hello")},
				},
			}))
			require.Len(t, em.batches, 1)
			assert.Equal(t, "cur-1", em.batches[0].NextCursor)

			require.NoError(t, onBatch(groupmessaging.SyncBatch{
				GroupID:    "g1",
				NextCursor: "cur-2",
				Items:      []groupmessaging.SyncMessageItem{},
			}))
			require.Len(t, em.batches, 2)

			require.NoError(t, onStatus(groupmessaging.SyncGroupStatus{
				GroupID: "g1", Status: "OK", HasMore: true, NextCursor: "cur-2", ResyncRequired: false, HistoryVersion: 7,
			}))
			require.NoError(t, onStatus(groupmessaging.SyncGroupStatus{
				GroupID: "g2", Status: "GROUP_NOT_FOUND", HasMore: false, NextCursor: "", ResyncRequired: true,
			}))
			require.NoError(t, onStatus(groupmessaging.SyncGroupStatus{
				GroupID: "g3", Status: "INTERNAL_ERROR", HasMore: false, NextCursor: "", ResyncRequired: false,
			}))
			return nil
		},
	}

	err := syncgroups.NewService(gms).Execute(context.Background(), syncgroups.Command{
		UserID:    "u1",
		DeviceID:  "d1",
		RequestID: "req-1",
		Groups: []groupmessaging.SyncGroupCursor{
			{GroupID: "g1", LastMessageID: "", HistoryVersion: 7, Epoch: 2},
			{GroupID: "g2", LastMessageID: "m0"},
			{GroupID: "g3", LastMessageID: ""},
		},
	}, em)
	require.NoError(t, err)

	require.Len(t, em.started, 1)
	assert.Equal(t, "req-1", em.started[0].RequestID)
	assert.Equal(t, int64(7), em.started[0].HistoryVersion)
	assert.Equal(t, "floor-1", em.started[0].StartCursor)

	require.Len(t, em.senderKeys, 1)
	assert.Equal(t, "req-1", em.senderKeys[0].RequestID)
	require.Len(t, em.senderKeys[0].Keys, 1)
	assert.Equal(t, base64.StdEncoding.EncodeToString([]byte("sk")), em.senderKeys[0].Keys[0].SKDM)

	require.Len(t, em.batches, 2)
	assert.Equal(t, "req-1", em.batches[0].RequestID)
	assert.Equal(t, base64.StdEncoding.EncodeToString([]byte("hello")), em.batches[0].Items[0].Ciphertext)

	require.Len(t, em.done, 1)
	assert.Equal(t, "req-1", em.done[0].RequestID)
	require.Len(t, em.done[0].Groups, 3)
	assert.Equal(t, "OK", em.done[0].Groups[0].Status)
	assert.True(t, em.done[0].Groups[0].HasMore)
	assert.Equal(t, int64(7), em.done[0].Groups[0].HistoryVersion)
	assert.Equal(t, "GROUP_NOT_FOUND", em.done[0].Groups[1].Status)
	assert.True(t, em.done[0].Groups[1].ResyncRequired)
	assert.Equal(t, "INTERNAL_ERROR", em.done[0].Groups[2].Status)
	assert.Empty(t, em.errs)
}

func TestExecute_SocketDisconnectedMidStream_ReturnsCanceledToGMSWithoutDoneOrError(t *testing.T) {
	var onBatchErr error
	secondBatchReached := false
	gms := &stubGMS{
		fn: func(
			_ context.Context,
			_ groupmessaging.SyncRequest,
			onBatch func(groupmessaging.SyncBatch) error,
			_ func(groupmessaging.SyncGroupStatus) error,
			_ func(groupmessaging.SyncStarted) error,
			_ func(groupmessaging.SyncSenderKeys) error,
		) error {
			if err := onBatch(groupmessaging.SyncBatch{GroupID: "g1", NextCursor: "c1"}); err != nil {
				onBatchErr = err
				return err
			}
			if err := onBatch(groupmessaging.SyncBatch{GroupID: "g1", NextCursor: "c2"}); err != nil {
				onBatchErr = err
				return err
			}
			secondBatchReached = true
			return nil
		},
	}

	em := &recordEmitter{found: true, dropAfter: 2}
	err := syncgroups.NewService(gms).Execute(context.Background(), syncgroups.Command{
		UserID: "u1", DeviceID: "d1", RequestID: "req-disc",
		Groups: []groupmessaging.SyncGroupCursor{{GroupID: "g1"}},
	}, em)
	require.NoError(t, err)
	assert.ErrorIs(t, onBatchErr, context.Canceled)
	assert.False(t, secondBatchReached)
	assert.Empty(t, em.done)
	assert.Empty(t, em.errs)
}

func TestExecute_SocketDisconnectedDuringStarted_ReturnsCanceledWithoutDoneOrError(t *testing.T) {
	var onStartedErr error
	batchReached := false
	gms := &stubGMS{
		fn: func(
			_ context.Context,
			_ groupmessaging.SyncRequest,
			onBatch func(groupmessaging.SyncBatch) error,
			_ func(groupmessaging.SyncGroupStatus) error,
			onStarted func(groupmessaging.SyncStarted) error,
			_ func(groupmessaging.SyncSenderKeys) error,
		) error {
			if err := onStarted(groupmessaging.SyncStarted{GroupID: "g1", HistoryVersion: 1}); err != nil {
				onStartedErr = err
				return err
			}
			batchReached = true
			return onBatch(groupmessaging.SyncBatch{GroupID: "g1"})
		},
	}

	em := &recordEmitter{found: true, dropOnStarted: true}
	err := syncgroups.NewService(gms).Execute(context.Background(), syncgroups.Command{
		UserID: "u1", DeviceID: "d1", RequestID: "req-disc-started",
		Groups: []groupmessaging.SyncGroupCursor{{GroupID: "g1"}},
	}, em)
	require.NoError(t, err)
	assert.ErrorIs(t, onStartedErr, context.Canceled)
	assert.False(t, batchReached)
	assert.Empty(t, em.done)
	assert.Empty(t, em.errs)
}

func TestExecute_SocketDisconnectedDuringSenderKeys_ReturnsCanceledWithoutDoneOrError(t *testing.T) {
	var onKeysErr error
	batchReached := false
	gms := &stubGMS{
		fn: func(
			_ context.Context,
			_ groupmessaging.SyncRequest,
			onBatch func(groupmessaging.SyncBatch) error,
			_ func(groupmessaging.SyncGroupStatus) error,
			_ func(groupmessaging.SyncStarted) error,
			onSenderKeys func(groupmessaging.SyncSenderKeys) error,
		) error {
			if err := onSenderKeys(groupmessaging.SyncSenderKeys{GroupID: "g1"}); err != nil {
				onKeysErr = err
				return err
			}
			batchReached = true
			return onBatch(groupmessaging.SyncBatch{GroupID: "g1"})
		},
	}

	em := &recordEmitter{found: true, dropOnSenderKeys: true}
	err := syncgroups.NewService(gms).Execute(context.Background(), syncgroups.Command{
		UserID: "u1", DeviceID: "d1", RequestID: "req-disc-keys",
		Groups: []groupmessaging.SyncGroupCursor{{GroupID: "g1"}},
	}, em)
	require.NoError(t, err)
	assert.ErrorIs(t, onKeysErr, context.Canceled)
	assert.False(t, batchReached)
	assert.Empty(t, em.done)
	assert.Empty(t, em.errs)
}

func TestExecute_ContextCanceled_EmitsNeitherDoneNorError(t *testing.T) {
	gms := &stubGMS{
		fn: func(
			context.Context,
			groupmessaging.SyncRequest,
			func(groupmessaging.SyncBatch) error,
			func(groupmessaging.SyncGroupStatus) error,
			func(groupmessaging.SyncStarted) error,
			func(groupmessaging.SyncSenderKeys) error,
		) error {
			return context.Canceled
		},
	}
	em := &recordEmitter{found: true}
	err := syncgroups.NewService(gms).Execute(context.Background(), syncgroups.Command{
		UserID: "u1", DeviceID: "d1", RequestID: "req-cancel",
		Groups: []groupmessaging.SyncGroupCursor{{GroupID: "g1"}},
	}, em)
	require.NoError(t, err)
	assert.Empty(t, em.done)
	assert.Empty(t, em.errs)
}

func TestExecute_ErrorMapping(t *testing.T) {
	tests := []struct {
		name     string
		gmsErr   error
		wantCode string
	}{
		{"timeout sentinel", port.ErrGRPCTimeout, groupmessaging.SyncErrTimeout},
		{"deadline exceeded", context.DeadlineExceeded, groupmessaging.SyncErrTimeout},
		{"invalid argument", port.ErrGRPCInvalidArgument, groupmessaging.SyncErrBadRequest},
		{"internal", port.ErrGRPCInternal, groupmessaging.SyncErrInternalError},
		{"unavailable", port.ErrGRPCUnavailable, groupmessaging.SyncErrInternalError},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			gms := &stubGMS{
				fn: func(
					context.Context,
					groupmessaging.SyncRequest,
					func(groupmessaging.SyncBatch) error,
					func(groupmessaging.SyncGroupStatus) error,
					func(groupmessaging.SyncStarted) error,
					func(groupmessaging.SyncSenderKeys) error,
				) error {
					return tc.gmsErr
				},
			}
			em := &recordEmitter{found: true}
			err := syncgroups.NewService(gms).Execute(context.Background(), syncgroups.Command{
				UserID: "u1", DeviceID: "d1", RequestID: "req-err",
				Groups: []groupmessaging.SyncGroupCursor{{GroupID: "g1"}},
			}, em)
			require.Error(t, err)
			assert.Empty(t, em.done)
			require.Len(t, em.errs, 1)
			assert.Equal(t, "req-err", em.errs[0].RequestID)
			assert.Equal(t, tc.wantCode, em.errs[0].Code)
		})
	}
}
