package heartbeat

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"socket-gateway-service/internal/application/socketsession"
	"socket-gateway-service/internal/domain/event"
	"socket-gateway-service/internal/domain/presence"
	"socket-gateway-service/internal/domain/routing"
)

// ---------------------------------------------------------------------------
// Hand-written fakes.
// ---------------------------------------------------------------------------

type emitCall struct {
	socketID string
	payload  any
}

type stubDispatcher struct {
	mu        sync.Mutex
	emitCalls []emitCall
	emitErr   error
}

func (d *stubDispatcher) EmitLocal(_ context.Context, socketID string, payload any) error {
	d.mu.Lock()
	d.emitCalls = append(d.emitCalls, emitCall{socketID, payload})
	d.mu.Unlock()
	return d.emitErr
}
func (d *stubDispatcher) RouteToUser(context.Context, string, any) error    { return nil }
func (d *stubDispatcher) RouteToUsers(context.Context, []string, any) error { return nil }
func (d *stubDispatcher) RouteToDevice(context.Context, string, string, any) error {
	return nil
}
func (d *stubDispatcher) Route(context.Context, routing.OutboundMessage) (routing.DeliveryOutcome, error) {
	return routing.DeliveryOutcome{}, nil
}

type publishCall struct {
	subject string
	data    []byte
}

type stubPublisher struct {
	mu    sync.Mutex
	calls []publishCall
	err   error
}

func (p *stubPublisher) Publish(_ context.Context, subject string, data []byte) error {
	p.mu.Lock()
	p.calls = append(p.calls, publishCall{subject, append([]byte(nil), data...)})
	p.mu.Unlock()
	return p.err
}

type stubHeartbeatMgr struct {
	mu       sync.Mutex
	touched  []routing.Session
}

func (m *stubHeartbeatMgr) Start(context.Context) error { return nil }
func (m *stubHeartbeatMgr) TouchSession(s routing.Session) {
	m.mu.Lock()
	m.touched = append(m.touched, s)
	m.mu.Unlock()
}

const (
	testSocketID = "sock-1"
	testUserID   = "user-1"
	testDeviceID = "device-1"
	testSubject  = "device.heartbeat"
)

type harness struct {
	uc       *UseCase
	sessions socketsession.SocketSessionStore
	dispatch *stubDispatcher
	pub      *stubPublisher
	hb       *stubHeartbeatMgr
}

func newHarness(t *testing.T) *harness {
	t.Helper()
	sessions := socketsession.NewSocketSessionStore()
	dispatch := &stubDispatcher{}
	pub := &stubPublisher{}
	hb := &stubHeartbeatMgr{}
	uc := NewUseCase(dispatch, pub, DeviceHeartbeatSubject(testSubject), sessions, hb)
	return &harness{uc, sessions, dispatch, pub, hb}
}

func (h *harness) withSession() {
	h.sessions.Set(testSocketID, socketsession.UserSessionData{
		UserID: testUserID, DeviceID: testDeviceID, Role: socketsession.RoleUserMobile,
		Platform: socketsession.PlatformAndroid,
		Active:   true,
	})
}

func (h *harness) withInactiveSession() {
	h.sessions.Set(testSocketID, socketsession.UserSessionData{
		UserID: testUserID, DeviceID: testDeviceID, Role: socketsession.RoleUserMobile,
		Platform: socketsession.PlatformAndroid,
		Active:   false,
	})
}

// ---------------------------------------------------------------------------
// Tests.
// ---------------------------------------------------------------------------

func TestHeartbeat_SuccessEmitsAckTouchesAndPublishes(t *testing.T) {
	h := newHarness(t)
	h.withSession()

	require.NoError(t, h.uc.Handle(context.Background(), testSocketID))

	// ACK emitted to the originating socket.
	require.Len(t, h.dispatch.emitCalls, 1)
	assert.Equal(t, testSocketID, h.dispatch.emitCalls[0].socketID)
	body := marshalJSON(t, h.dispatch.emitCalls[0].payload)
	assert.Equal(t, event.HeartbeatAck, body["event"])

	// Session TTL touched with the socket id.
	require.Len(t, h.hb.touched, 1)
	assert.Equal(t, routing.SocketID(testSocketID), h.hb.touched[0].SocketID)

	// NATS heartbeat published with identity payload.
	require.Len(t, h.pub.calls, 1)
	assert.Equal(t, testSubject, h.pub.calls[0].subject)
	var hbPayload presence.DeviceHeartbeat
	require.NoError(t, json.Unmarshal(h.pub.calls[0].data, &hbPayload))
	assert.Equal(t, testUserID, hbPayload.UserID)
	assert.Equal(t, testDeviceID, hbPayload.DeviceID)
	assert.Equal(t, socketsession.PlatformAndroid, hbPayload.Platform)
}

func TestHeartbeat_EmitErrorPropagatesAndSkipsRest(t *testing.T) {
	h := newHarness(t)
	h.dispatch.emitErr = errors.New("emit boom")
	h.withSession()

	err := h.uc.Handle(context.Background(), testSocketID)
	require.Error(t, err)
	assert.Empty(t, h.hb.touched, "no touch after a failed ack")
	assert.Empty(t, h.pub.calls, "no publish after a failed ack")
}

func TestHeartbeat_MissingSessionStillAcksButSkipsPublish(t *testing.T) {
	h := newHarness(t)
	// no session

	require.NoError(t, h.uc.Handle(context.Background(), testSocketID))
	assert.Len(t, h.dispatch.emitCalls, 1, "keep-alive ack still sent")
	assert.Empty(t, h.hb.touched)
	assert.Empty(t, h.pub.calls, "no publish with empty identity")
}

func TestHeartbeat_PublishErrorSwallowed(t *testing.T) {
	h := newHarness(t)
	h.pub.err = errors.New("nats down")
	h.withSession()

	// Publish failure must not fail the heartbeat — the client already acked.
	require.NoError(t, h.uc.Handle(context.Background(), testSocketID))
	assert.Len(t, h.pub.calls, 1)
	assert.Len(t, h.hb.touched, 1)
}

func TestHeartbeat_InactiveSkipsPresencePublish(t *testing.T) {
	h := newHarness(t)
	h.withInactiveSession()

	require.NoError(t, h.uc.Handle(context.Background(), testSocketID))

	assert.Len(t, h.dispatch.emitCalls, 1, "keep-alive ack still sent")
	assert.Len(t, h.hb.touched, 1, "routing TTL still refreshed")
	assert.Empty(t, h.pub.calls, "background socket must not refresh presence")
}

func marshalJSON(t *testing.T, v any) map[string]any {
	t.Helper()
	raw, err := json.Marshal(v)
	require.NoError(t, err)
	var out map[string]any
	require.NoError(t, json.Unmarshal(raw, &out))
	return out
}
