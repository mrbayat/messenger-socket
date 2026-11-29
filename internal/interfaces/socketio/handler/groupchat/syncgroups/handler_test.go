package syncgroups

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"socket-gateway-service/internal/application/socketsession"
	syncgroupsuc "socket-gateway-service/internal/application/usecase/syncgroups"
	"socket-gateway-service/internal/domain/event"
	"socket-gateway-service/internal/domain/groupmessaging"
	domainresponse "socket-gateway-service/internal/domain/response"
	"socket-gateway-service/internal/domain/routing"
)

const (
	testReqID1 = "018f0000-0000-7000-8000-000000000001"
	testReqID2 = "018f0000-0000-7000-8000-000000000002"
	testReqID3 = "018f0000-0000-7000-8000-000000000003"
	testReqID4 = "018f0000-0000-7000-8000-000000000004"
	testReqID5 = "018f0000-0000-7000-8000-000000000005"
	testReqID6 = "018f0000-0000-7000-8000-000000000006"
	testReqID7 = "018f0000-0000-7000-8000-000000000007"
	testGrpID1 = "018f0000-0000-7000-8000-000000000010"
)

type stubSessions struct {
	data socketsession.UserSessionData
	ok   bool
}

func (s *stubSessions) Set(string, socketsession.UserSessionData) {}
func (s *stubSessions) Get(string) (socketsession.UserSessionData, bool) {
	return s.data, s.ok
}
func (s *stubSessions) Delete(string)                                {}
func (s *stubSessions) UpdateTokenExpireTime(string, time.Time) bool { return false }
func (s *stubSessions) SetActive(string, bool) (bool, bool)          { return false, false }

type stubDispatch struct {
	mu    sync.Mutex
	emits []any
	found bool
}

func (d *stubDispatch) EmitLocal(_ context.Context, _ string, payload any) error {
	d.mu.Lock()
	d.emits = append(d.emits, payload)
	d.mu.Unlock()
	return nil
}

func (d *stubDispatch) EmitLocalChecked(_ context.Context, _ string, payload any) (bool, error) {
	d.mu.Lock()
	d.emits = append(d.emits, payload)
	found := d.found
	d.mu.Unlock()
	return found, nil
}

func (d *stubDispatch) snapshot() []any {
	d.mu.Lock()
	defer d.mu.Unlock()
	out := make([]any, len(d.emits))
	copy(out, d.emits)
	return out
}

func (d *stubDispatch) RouteToUser(context.Context, string, any) error    { return nil }
func (d *stubDispatch) RouteToUsers(context.Context, []string, any) error { return nil }
func (d *stubDispatch) RouteToDevice(context.Context, string, string, any) error {
	return nil
}
func (d *stubDispatch) Route(context.Context, routing.OutboundMessage) (routing.DeliveryOutcome, error) {
	return routing.DeliveryOutcome{}, nil
}

type stubErrors struct {
	mu            sync.Mutex
	badRequest    int
	internalError int
}

func (e *stubErrors) EmitBadRequest(context.Context, string) error {
	e.mu.Lock()
	e.badRequest++
	e.mu.Unlock()
	return nil
}
func (e *stubErrors) EmitInternalError(context.Context, string) error {
	e.mu.Lock()
	e.internalError++
	e.mu.Unlock()
	return nil
}
func (e *stubErrors) EmitNotFound(context.Context, string) error           { return nil }
func (e *stubErrors) EmitAccessDenied(context.Context, string) error       { return nil }
func (e *stubErrors) EmitAccessTokenExpired(context.Context, string) error { return nil }

type stubUC struct {
	fn func(ctx context.Context, cmd syncgroupsuc.Command, emit syncgroupsuc.Emitter) error
}

func (u *stubUC) Execute(ctx context.Context, cmd syncgroupsuc.Command, emit syncgroupsuc.Emitter) error {
	return u.fn(ctx, cmd, emit)
}

func makeSyncArgs(reqID string) []any {
	return []any{map[string]any{
		"requestId": reqID,
		"groups":    []map[string]any{{"groupId": testGrpID1, "lastMessageId": ""}},
	}}
}

func TestHandle_FiveConcurrentStreams_SixthRejected_ReleasesSlot_AndSocketsIndependent(t *testing.T) {
	started := make(chan string, 10)
	gates := map[string]chan struct{}{
		testReqID1: make(chan struct{}),
		testReqID2: make(chan struct{}),
		testReqID3: make(chan struct{}),
		testReqID4: make(chan struct{}),
		testReqID5: make(chan struct{}),
		testReqID7: make(chan struct{}),
	}
	var canceled atomic.Int32

	uc := &stubUC{
		fn: func(ctx context.Context, cmd syncgroupsuc.Command, emit syncgroupsuc.Emitter) error {
			started <- cmd.RequestID
			gate := gates[cmd.RequestID]
			if gate == nil {
				return emit.EmitDone(ctx, groupmessaging.SyncDoneData{RequestID: cmd.RequestID, Groups: []groupmessaging.SyncDoneGroupItem{}})
			}
			select {
			case <-gate:
				return emit.EmitDone(ctx, groupmessaging.SyncDoneData{RequestID: cmd.RequestID, Groups: []groupmessaging.SyncDoneGroupItem{}})
			case <-ctx.Done():
				canceled.Add(1)
				return ctx.Err()
			}
		},
	}

	dispatch := &stubDispatch{found: true}
	h := NewHandler(
		&stubSessions{ok: true, data: socketsession.UserSessionData{UserID: "u1", DeviceID: "d1"}},
		uc,
		dispatch,
		&stubErrors{},
		MaxSyncGroups(5),
		SyncStreamTimeout(5*time.Second),
		MaxConcurrentSyncsPerSocket(5),
	)
	stateSock1 := newSocketSyncState(5)
	stateSock2 := newSocketSyncState(5)
	isConn := func() bool { return true }

	// Open 5 concurrent streams on socket 1.
	for _, id := range []string{testReqID1, testReqID2, testReqID3, testReqID4, testReqID5} {
		require.NoError(t, h.handle(context.Background(), "s1", isConn, stateSock1, makeSyncArgs(id)))
	}
	for range 5 {
		<-started
	}
	assert.Equal(t, 5, stateSock1.activeCount())
	assert.Equal(t, int32(0), canceled.Load())

	// 6th stream on socket 1 must be rejected immediately without canceling existing 5.
	require.NoError(t, h.handle(context.Background(), "s1", isConn, stateSock1, makeSyncArgs(testReqID6)))
	assert.Equal(t, 5, stateSock1.activeCount())
	assert.Equal(t, int32(0), canceled.Load())

	emits := dispatch.snapshot()
	require.Len(t, emits, 1)
	errResp, ok := emits[0].(domainresponse.ResponsePayload[groupmessaging.SyncErrorData])
	require.True(t, ok)
	assert.Equal(t, event.GroupSyncError, errResp.Event)
	assert.Equal(t, testReqID6, errResp.Data.RequestID)
	assert.Equal(t, groupmessaging.SyncErrTooManyConcurrentSyncs, errResp.Data.Code)

	// Socket 2 (even same user/device) has its own independent 5-stream budget.
	require.NoError(t, h.handle(context.Background(), "s2", isConn, stateSock2, makeSyncArgs(testReqID6)))
	assert.Equal(t, testReqID6, <-started)

	// Finish stream 1 on socket 1 -> frees slot -> 7th request is accepted.
	close(gates[testReqID1])
	require.Eventually(t, func() bool { return stateSock1.activeCount() == 4 }, 2*time.Second, 10*time.Millisecond)

	require.NoError(t, h.handle(context.Background(), "s1", isConn, stateSock1, makeSyncArgs(testReqID7)))
	assert.Equal(t, testReqID7, <-started)
	assert.Equal(t, 5, stateSock1.activeCount())

	// Release remaining streams cleanly.
	for _, id := range []string{testReqID2, testReqID3, testReqID4, testReqID5, testReqID7} {
		close(gates[id])
	}
	require.Eventually(t, func() bool { return stateSock1.activeCount() == 0 && stateSock2.activeCount() == 0 }, 2*time.Second, 10*time.Millisecond)
	assert.Equal(t, int32(0), canceled.Load())
}

func TestHandle_DisconnectCancelsAllFiveActiveStreamsAndSuppressesEmits(t *testing.T) {
	started := make(chan struct{}, 5)
	done := make(chan struct{}, 5)

	uc := &stubUC{
		fn: func(ctx context.Context, cmd syncgroupsuc.Command, emit syncgroupsuc.Emitter) error {
			started <- struct{}{}
			<-ctx.Done()
			// Even if usecase attempts to emit after cancel, handler suppresses it.
			_, _ = emit.EmitBatch(ctx, groupmessaging.SyncBatchData{RequestID: cmd.RequestID, GroupID: testGrpID1, Items: []groupmessaging.SyncBatchItem{}})
			_ = emit.EmitDone(ctx, groupmessaging.SyncDoneData{RequestID: cmd.RequestID, Groups: []groupmessaging.SyncDoneGroupItem{}})
			_ = emit.EmitError(ctx, groupmessaging.SyncErrorData{RequestID: cmd.RequestID, Code: groupmessaging.SyncErrInternalError})
			done <- struct{}{}
			return ctx.Err()
		},
	}

	dispatch := &stubDispatch{found: true}
	h := NewHandler(
		&stubSessions{ok: true, data: socketsession.UserSessionData{UserID: "u1", DeviceID: "d1"}},
		uc,
		dispatch,
		&stubErrors{},
		MaxSyncGroups(5),
		SyncStreamTimeout(5*time.Second),
		MaxConcurrentSyncsPerSocket(5),
	)
	state := newSocketSyncState(5)
	var connected atomic.Bool
	connected.Store(true)

	for _, id := range []string{testReqID1, testReqID2, testReqID3, testReqID4, testReqID5} {
		require.NoError(t, h.handle(context.Background(), "s1", connected.Load, state, makeSyncArgs(id)))
	}
	for range 5 {
		<-started
	}

	connected.Store(false)
	state.close()

	for range 5 {
		<-done
	}
	require.Eventually(t, func() bool { return state.activeCount() == 0 }, 2*time.Second, 10*time.Millisecond)
	assert.Empty(t, dispatch.snapshot())
}

func TestHandle_SingleStreamErrorDoesNotCancelSiblingStreams(t *testing.T) {
	started := make(chan string, 2)
	releaseSibling := make(chan struct{})
	siblingCanceled := atomic.Bool{}

	uc := &stubUC{
		fn: func(ctx context.Context, cmd syncgroupsuc.Command, emit syncgroupsuc.Emitter) error {
			started <- cmd.RequestID
			if cmd.RequestID == testReqID1 {
				_ = emit.EmitError(ctx, groupmessaging.SyncErrorData{RequestID: cmd.RequestID, Code: groupmessaging.SyncErrInternalError})
				return errors.New("gms boom")
			}
			select {
			case <-releaseSibling:
				return emit.EmitDone(ctx, groupmessaging.SyncDoneData{RequestID: cmd.RequestID, Groups: []groupmessaging.SyncDoneGroupItem{}})
			case <-ctx.Done():
				siblingCanceled.Store(true)
				return ctx.Err()
			}
		},
	}

	dispatch := &stubDispatch{found: true}
	h := NewHandler(
		&stubSessions{ok: true, data: socketsession.UserSessionData{UserID: "u1", DeviceID: "d1"}},
		uc,
		dispatch,
		&stubErrors{},
		MaxSyncGroups(5),
		SyncStreamTimeout(5*time.Second),
		MaxConcurrentSyncsPerSocket(5),
	)
	state := newSocketSyncState(5)
	isConn := func() bool { return true }

	require.NoError(t, h.handle(context.Background(), "s1", isConn, state, makeSyncArgs(testReqID2)))
	<-started
	require.NoError(t, h.handle(context.Background(), "s1", isConn, state, makeSyncArgs(testReqID1)))
	<-started

	// Stream 1 failed; stream 2 must remain active and uncanceled.
	require.Eventually(t, func() bool { return state.activeCount() == 1 }, 2*time.Second, 10*time.Millisecond)
	assert.False(t, siblingCanceled.Load())

	close(releaseSibling)
	require.Eventually(t, func() bool { return state.activeCount() == 0 }, 2*time.Second, 10*time.Millisecond)
	assert.False(t, siblingCanceled.Load())
}

func TestHandle_NonBlockingReturnWhileStreamRuns(t *testing.T) {
	release := make(chan struct{})
	defer close(release)

	uc := &stubUC{
		fn: func(ctx context.Context, _ syncgroupsuc.Command, _ syncgroupsuc.Emitter) error {
			select {
			case <-release:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		},
	}

	h := NewHandler(
		&stubSessions{ok: true, data: socketsession.UserSessionData{UserID: "u1", DeviceID: "d1"}},
		uc,
		&stubDispatch{found: true},
		&stubErrors{},
		MaxSyncGroups(5),
		SyncStreamTimeout(5*time.Second),
		MaxConcurrentSyncsPerSocket(5),
	)
	state := newSocketSyncState(5)

	start := time.Now()
	require.NoError(t, h.handle(context.Background(), "s1", func() bool { return true }, state, makeSyncArgs(testReqID1)))
	assert.Less(t, time.Since(start), 50*time.Millisecond, "handle must return immediately without blocking lanes.Group")
}

func TestHandle_PanicInStreamGoroutine_RecoversAndReleasesSlot(t *testing.T) {
	uc := &stubUC{
		fn: func(context.Context, syncgroupsuc.Command, syncgroupsuc.Emitter) error {
			panic("boom")
		},
	}

	dispatch := &stubDispatch{found: true}
	h := NewHandler(
		&stubSessions{ok: true, data: socketsession.UserSessionData{UserID: "u1", DeviceID: "d1"}},
		uc,
		dispatch,
		&stubErrors{},
		MaxSyncGroups(5),
		SyncStreamTimeout(5*time.Second),
		MaxConcurrentSyncsPerSocket(2),
	)
	state := newSocketSyncState(2)

	require.NoError(t, h.handle(context.Background(), "s1", func() bool { return true }, state, makeSyncArgs(testReqID1)))

	require.Eventually(t, func() bool { return state.activeCount() == 0 && len(dispatch.snapshot()) == 1 }, 2*time.Second, 10*time.Millisecond)
	emits := dispatch.snapshot()
	errResp, ok := emits[0].(domainresponse.ResponsePayload[groupmessaging.SyncErrorData])
	require.True(t, ok)
	assert.Equal(t, event.GroupSyncError, errResp.Event)
	assert.Equal(t, testReqID1, errResp.Data.RequestID)
	assert.Equal(t, groupmessaging.SyncErrInternalError, errResp.Data.Code)
}

func TestHandle_ValidationFailures(t *testing.T) {
	t.Run("invalid payload without valid requestId emits standard BAD_REQUEST", func(t *testing.T) {
		dispatch := &stubDispatch{found: true}
		errs := &stubErrors{}
		h := NewHandler(
			&stubSessions{ok: true, data: socketsession.UserSessionData{UserID: "u1", DeviceID: "d1"}},
			&stubUC{},
			dispatch,
			errs,
			MaxSyncGroups(5),
			SyncStreamTimeout(5*time.Second),
			MaxConcurrentSyncsPerSocket(5),
		)
		state := newSocketSyncState(5)

		require.NoError(t, h.handle(context.Background(), "s1", func() bool { return true }, state, []any{"not-json"}))
		require.NoError(t, h.handle(context.Background(), "s1", func() bool { return true }, state, []any{map[string]any{
			"requestId": "not-uuidv7",
			"groups":    []map[string]any{{"groupId": testGrpID1}},
		}}))

		assert.Equal(t, 2, errs.badRequest)
		assert.Empty(t, dispatch.snapshot())
	})

	t.Run("valid requestId with invalid groups emits group:sync:error BAD_REQUEST", func(t *testing.T) {
		dispatch := &stubDispatch{found: true}
		errs := &stubErrors{}
		h := NewHandler(
			&stubSessions{ok: true, data: socketsession.UserSessionData{UserID: "u1", DeviceID: "d1"}},
			&stubUC{},
			dispatch,
			errs,
			MaxSyncGroups(5),
			SyncStreamTimeout(5*time.Second),
			MaxConcurrentSyncsPerSocket(5),
		)
		state := newSocketSyncState(5)

		require.NoError(t, h.handle(context.Background(), "s1", func() bool { return true }, state, []any{map[string]any{
			"requestId": testReqID1,
			"groups":    []map[string]any{},
		}}))

		emits := dispatch.snapshot()
		require.Len(t, emits, 1)
		errResp, ok := emits[0].(domainresponse.ResponsePayload[groupmessaging.SyncErrorData])
		require.True(t, ok)
		assert.Equal(t, event.GroupSyncError, errResp.Event)
		assert.Equal(t, testReqID1, errResp.Data.RequestID)
		assert.Equal(t, groupmessaging.SyncErrBadRequest, errResp.Data.Code)
		assert.Equal(t, 0, errs.badRequest)
	})

	t.Run("valid requestId with negative epoch or historyVersion emits group:sync:error BAD_REQUEST without calling uc", func(t *testing.T) {
		for _, tc := range []struct {
			name  string
			group map[string]any
		}{
			{"negative epoch", map[string]any{"groupId": testGrpID1, "epoch": -1, "historyVersion": 0}},
			{"negative historyVersion", map[string]any{"groupId": testGrpID1, "epoch": 0, "historyVersion": -1}},
		} {
			t.Run(tc.name, func(t *testing.T) {
				var ucCalled atomic.Bool
				uc := &stubUC{
					fn: func(context.Context, syncgroupsuc.Command, syncgroupsuc.Emitter) error {
						ucCalled.Store(true)
						return nil
					},
				}
				dispatch := &stubDispatch{found: true}
				errs := &stubErrors{}
				h := NewHandler(
					&stubSessions{ok: true, data: socketsession.UserSessionData{UserID: "u1", DeviceID: "d1"}},
					uc,
					dispatch,
					errs,
					MaxSyncGroups(5),
					SyncStreamTimeout(5*time.Second),
					MaxConcurrentSyncsPerSocket(5),
				)
				state := newSocketSyncState(5)

				require.NoError(t, h.handle(context.Background(), "s1", func() bool { return true }, state, []any{map[string]any{
					"requestId": testReqID1,
					"groups":    []map[string]any{tc.group},
				}}))

				assert.False(t, ucCalled.Load())
				assert.Equal(t, 0, state.activeCount())
				assert.Equal(t, 0, errs.badRequest)
				emits := dispatch.snapshot()
				require.Len(t, emits, 1)
				errResp, ok := emits[0].(domainresponse.ResponsePayload[groupmessaging.SyncErrorData])
				require.True(t, ok)
				assert.Equal(t, event.GroupSyncError, errResp.Event)
				assert.Equal(t, testReqID1, errResp.Data.RequestID)
				assert.Equal(t, groupmessaging.SyncErrBadRequest, errResp.Data.Code)
			})
		}
	})
}

func TestSocketSyncEmitter_StartedAndSenderKeys_AndDisconnectSuppression(t *testing.T) {
	dispatch := &stubDispatch{found: true}
	h := NewHandler(
		&stubSessions{ok: true, data: socketsession.UserSessionData{UserID: "u1", DeviceID: "d1"}},
		&stubUC{},
		dispatch,
		&stubErrors{},
		MaxSyncGroups(5),
		SyncStreamTimeout(5*time.Second),
		MaxConcurrentSyncsPerSocket(5),
	)
	state := newSocketSyncState(5)
	var connected atomic.Bool
	connected.Store(true)

	em := &socketSyncEmitter{
		handler:     h,
		socketID:    "s1",
		connCtx:     state.connCtx,
		isConnected: connected.Load,
	}

	found, err := em.EmitStarted(context.Background(), groupmessaging.SyncStartedData{
		RequestID:      testReqID1,
		GroupID:        testGrpID1,
		HistoryVersion: 3,
		ResyncRequired: false,
		StartCursor:    "cur-0",
	})
	require.NoError(t, err)
	assert.True(t, found)

	found, err = em.EmitSenderKeys(context.Background(), groupmessaging.SyncSenderKeysData{
		RequestID: testReqID1,
		GroupID:   testGrpID1,
		Keys:      []groupmessaging.GetKeysAckItem{},
	})
	require.NoError(t, err)
	assert.True(t, found)

	emits := dispatch.snapshot()
	require.Len(t, emits, 2)
	startedResp, ok := emits[0].(domainresponse.ResponsePayload[groupmessaging.SyncStartedData])
	require.True(t, ok)
	assert.Equal(t, event.GroupSyncStarted, startedResp.Event)
	assert.Equal(t, int64(3), startedResp.Data.HistoryVersion)

	keysResp, ok := emits[1].(domainresponse.ResponsePayload[groupmessaging.SyncSenderKeysData])
	require.True(t, ok)
	assert.Equal(t, event.GroupSyncSenderKeys, keysResp.Event)
	assert.Equal(t, testGrpID1, keysResp.Data.GroupID)

	// After state.close() / disconnect, both emitters must suppress dispatch and return (false, nil).
	connected.Store(false)
	state.close()

	found, err = em.EmitStarted(context.Background(), groupmessaging.SyncStartedData{RequestID: testReqID1, GroupID: testGrpID1})
	require.NoError(t, err)
	assert.False(t, found)

	found, err = em.EmitSenderKeys(context.Background(), groupmessaging.SyncSenderKeysData{RequestID: testReqID1, GroupID: testGrpID1})
	require.NoError(t, err)
	assert.False(t, found)

	assert.Len(t, dispatch.snapshot(), 2)
}
