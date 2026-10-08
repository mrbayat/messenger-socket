package callstart

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"socket-gateway-service/internal/application/port"
	"socket-gateway-service/internal/application/service/callincomingpersist"
	"socket-gateway-service/internal/application/service/eventdispatcher"
	"socket-gateway-service/internal/application/socketsession"
	"socket-gateway-service/internal/domain/call"
	"socket-gateway-service/internal/domain/deviceeventstore"
	"socket-gateway-service/internal/domain/event"
	domainresponse "socket-gateway-service/internal/domain/response"
	"socket-gateway-service/internal/domain/routing"
)

const (
	testSocketID     = "sock-caller"
	testCallerID     = "01920c6a-8b2e-7c3d-9e4f-0a1b2c3d4e5f"
	testCalleeID     = "01920c6a-8b2f-7000-8000-000000000001"
	testCallerDevice = "caller-device"
	testCalleeMobile = "callee-mobile"
	testCalleeWeb    = "callee-web"
	testCallRoomID   = "01920c6a-8b30-7000-8000-000000000002"
)

// opLog records the order of side effects across the stubs.
type opLog struct {
	mu  sync.Mutex
	ops []string
}

func (l *opLog) add(op string) {
	l.mu.Lock()
	l.ops = append(l.ops, op)
	l.mu.Unlock()
}

func (l *opLog) snapshot() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]string(nil), l.ops...)
}

type harness struct {
	log      *opLog
	state    *stubCallState
	store    *stubStore
	dispatch *stubDispatcher
	notify   *stubNotification
	handler  *Handler
}

func newHarness() *harness {
	log := &opLog{}
	h := &harness{
		log:      log,
		state:    &stubCallState{log: log},
		store:    &stubStore{log: log},
		dispatch: &stubDispatcher{log: log},
		notify:   &stubNotification{},
	}
	h.handler = NewHandler(
		stubValidator{},
		stubSessions{session: socketsession.UserSessionData{UserID: testCallerID, DeviceID: testCallerDevice, DisplayName: "Alice"}},
		stubPermission{},
		stubIDGen{},
		h.state,
		h.dispatch,
		callincomingpersist.NewService(h.store, eventdispatcher.NewService(h.dispatch)),
		h.notify,
		stubErrors{},
	)
	return h
}

func startArgs() []any {
	return []any{map[string]any{
		"calleeId": testCalleeID,
		"callType": string(call.CallTypeVoice),
		"chatType": string(call.ChatTypeDirect),
		"envelopes": []map[string]any{
			{"receiverDeviceID": testCalleeMobile, "ciphertext": "c1"},
			{"receiverDeviceID": testCalleeWeb, "ciphertext": "c2"},
		},
	}}
}

func TestStart_PersistsIncomingOnlyAfterBothRedisWrites(t *testing.T) {
	h := newHarness()

	require.NoError(t, h.handler.handle(context.Background(), testSocketID, startArgs()))

	ops := h.log.snapshot()
	appendAt := indexOf(ops, "append")
	require.NotEqual(t, -1, appendAt)
	assert.Less(t, indexOf(ops, "create"), appendAt)
	assert.Less(t, indexOf(ops, "add-member"), appendAt)
	assert.Less(t, appendAt, indexOf(ops, "emit-local"), "call:ringing only after the incoming rows are durable")

	require.Len(t, h.store.entries, 2)
	ringing, ok := h.dispatch.local[0].(domainresponse.ResponsePayload[call.StartCallRingingData])
	require.True(t, ok)
	assert.Equal(t, event.CallRinging, ringing.Event)
	assert.Equal(t, testCallRoomID, ringing.Data.CallRoomID)
	assert.Equal(t, 1, h.notify.calls)
}

func TestStart_RedisWriteFails_NoIncomingRowAndNoEmit(t *testing.T) {
	for _, tc := range []struct {
		name  string
		setup func(*stubCallState)
	}{
		{"create_call", func(s *stubCallState) { s.createErr = errors.New("redis down") }},
		{"add_member", func(s *stubCallState) { s.addErr = errors.New("redis down") }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness()
			tc.setup(h.state)

			require.Error(t, h.handler.handle(context.Background(), testSocketID, startArgs()))

			assert.Equal(t, 0, h.store.calls, "a failed Redis write must not leave a replayable call:incoming row")
			assert.Empty(t, h.dispatch.local)
			assert.Empty(t, h.dispatch.device)
			assert.Equal(t, 0, h.notify.calls)
		})
	}
}

func TestStart_PersistFails_NoEmit(t *testing.T) {
	h := newHarness()
	h.store.err = errors.New("store down")

	require.Error(t, h.handler.handle(context.Background(), testSocketID, startArgs()))

	assert.Equal(t, 1, h.store.calls)
	assert.Empty(t, h.dispatch.local)
	assert.Empty(t, h.dispatch.device)
	assert.Equal(t, 0, h.notify.calls)
}

func indexOf(ops []string, op string) int {
	for i, o := range ops {
		if o == op {
			return i
		}
	}
	return -1
}

type stubValidator struct{}

func (stubValidator) Validate(call.StartCallPayload) error { return nil }

type stubSessions struct {
	session socketsession.UserSessionData
}

func (s stubSessions) Set(string, socketsession.UserSessionData) {}
func (s stubSessions) Get(string) (socketsession.UserSessionData, bool) {
	return s.session, true
}
func (s stubSessions) Delete(string)                                {}
func (s stubSessions) UpdateTokenExpireTime(string, time.Time) bool { return false }
func (s stubSessions) SetActive(string, bool) (bool, bool)          { return false, false }

type stubPermission struct{}

func (stubPermission) CanCall(context.Context, string, string) (call.CallPermission, error) {
	return call.CallPermissionAllowed, nil
}

type stubIDGen struct{}

func (stubIDGen) NewCallRoomID() string { return testCallRoomID }

type stubCallState struct {
	log       *opLog
	createErr error
	addErr    error
}

func (s *stubCallState) CreateCall(context.Context, string, call.CallSignalingData) error {
	s.log.add("create")
	return s.createErr
}
func (s *stubCallState) AddCallMember(context.Context, string, string, string) error {
	s.log.add("add-member")
	return s.addErr
}
func (s *stubCallState) GetCall(context.Context, string) (call.CallSignalingData, bool, error) {
	return call.CallSignalingData{}, false, nil
}
func (s *stubCallState) RequireCall(context.Context, string) (call.CallSignalingData, error) {
	return call.CallSignalingData{}, nil
}
func (s *stubCallState) UpdateCallStatus(context.Context, string, call.CallStatus) error {
	return nil
}
func (s *stubCallState) RequireCallMember(context.Context, string, string) (call.CallSignalingData, error) {
	return call.CallSignalingData{}, nil
}
func (s *stubCallState) ClaimDirectAccept(context.Context, string, string, string, string) (call.DirectAcceptClaim, error) {
	return call.DirectAcceptClaimed, nil
}
func (s *stubCallState) RemoveCallMember(context.Context, string, string) error { return nil }
func (s *stubCallState) ListCallMembers(context.Context, string, string) ([]call.CallMember, error) {
	return nil, nil
}

type stubStore struct {
	log     *opLog
	err     error
	calls   int
	entries []deviceeventstore.AppendEntry
}

func (s *stubStore) LoadBatch(context.Context, string, int64) (port.LoadBatchResult, error) {
	return port.LoadBatchResult{}, nil
}
func (s *stubStore) AppendBatch(_ context.Context, entries []deviceeventstore.AppendEntry) ([]deviceeventstore.AppendedEvent, error) {
	s.log.add("append")
	s.calls++
	s.entries = entries
	if s.err != nil {
		return nil, s.err
	}
	out := make([]deviceeventstore.AppendedEvent, len(entries))
	for i, e := range entries {
		out[i] = deviceeventstore.AppendedEvent{DeviceID: e.DeviceID, DeviceSeq: int64(i + 1)}
	}
	return out, nil
}

type stubDispatcher struct {
	log    *opLog
	mu     sync.Mutex
	local  []any
	device []any
}

func (d *stubDispatcher) EmitLocal(_ context.Context, _ string, payload any) error {
	d.log.add("emit-local")
	d.mu.Lock()
	d.local = append(d.local, payload)
	d.mu.Unlock()
	return nil
}
func (d *stubDispatcher) RouteToUser(context.Context, string, any) error    { return nil }
func (d *stubDispatcher) RouteToUsers(context.Context, []string, any) error { return nil }
func (d *stubDispatcher) RouteToDevice(_ context.Context, _, _ string, payload any) error {
	d.mu.Lock()
	d.device = append(d.device, payload)
	d.mu.Unlock()
	return nil
}
func (d *stubDispatcher) Route(_ context.Context, msg routing.OutboundMessage) (routing.DeliveryOutcome, error) {
	d.mu.Lock()
	d.device = append(d.device, msg)
	d.mu.Unlock()
	return routing.DeliveryOutcome{}, nil
}

type stubNotification struct {
	calls int
}

func (n *stubNotification) Process(context.Context, string, string, string, string, string, string, string) {
	n.calls++
}

type stubErrors struct{}

func (stubErrors) EmitBadRequest(context.Context, string) error         { return nil }
func (stubErrors) EmitInternalError(context.Context, string) error      { return nil }
func (stubErrors) EmitNotFound(context.Context, string) error           { return nil }
func (stubErrors) EmitAccessDenied(context.Context, string) error       { return nil }
func (stubErrors) EmitAccessTokenExpired(context.Context, string) error { return nil }
