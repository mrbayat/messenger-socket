package appstate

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

type stubErrors struct {
	mu            sync.Mutex
	badRequestIDs []string
}

func (e *stubErrors) EmitBadRequest(_ context.Context, socketID string) error {
	e.mu.Lock()
	e.badRequestIDs = append(e.badRequestIDs, socketID)
	e.mu.Unlock()
	return nil
}
func (e *stubErrors) EmitInternalError(context.Context, string) error      { return nil }
func (e *stubErrors) EmitNotFound(context.Context, string) error           { return nil }
func (e *stubErrors) EmitAccessDenied(context.Context, string) error       { return nil }
func (e *stubErrors) EmitAccessTokenExpired(context.Context, string) error { return nil }

const (
	testSocketID      = "sock-1"
	testUserID        = "user-1"
	testDeviceID      = "device-1"
	testOnlineSubject = "device.online"
	testOfflineSubj   = "device.offline"
)

type harness struct {
	svc      *Service
	sessions socketsession.SocketSessionStore
	dispatch *stubDispatcher
	pub      *stubPublisher
	errors   *stubErrors
}

func newHarness(t *testing.T) *harness {
	t.Helper()
	sessions := socketsession.NewSocketSessionStore()
	dispatch := &stubDispatcher{}
	pub := &stubPublisher{}
	errs := &stubErrors{}
	svc := NewService(
		sessions, dispatch, errs, pub,
		DeviceOnlineSubject(testOnlineSubject),
		DeviceOfflineSubject(testOfflineSubj),
	)
	return &harness{svc, sessions, dispatch, pub, errs}
}

func (h *harness) withSession(active bool) {
	h.sessions.Set(testSocketID, socketsession.UserSessionData{
		UserID: testUserID, DeviceID: testDeviceID,
		Role:     socketsession.RoleUserMobile,
		Platform: socketsession.PlatformAndroid,
		Active:   active,
	})
}

// ---------------------------------------------------------------------------
// Request validation.
// ---------------------------------------------------------------------------

func TestRequest_Validate(t *testing.T) {
	assert.True(t, Request{AppState: socketsession.AppStateForeground}.Validate())
	assert.True(t, Request{AppState: socketsession.AppStateBackground}.Validate())
	assert.True(t, Request{AppState: ""}.Validate(), "empty defaults to foreground")
	assert.False(t, Request{AppState: "idle"}.Validate())
}

// ---------------------------------------------------------------------------
// Use case.
// ---------------------------------------------------------------------------

func TestAppState_ForegroundPublishesOnline(t *testing.T) {
	h := newHarness(t)
	h.withSession(false)

	require.NoError(t, h.svc.Handle(context.Background(), testSocketID, Request{
		AppState: socketsession.AppStateForeground,
	}))

	got, ok := h.sessions.Get(testSocketID)
	require.True(t, ok)
	assert.True(t, got.Active)

	require.Len(t, h.pub.calls, 1)
	assert.Equal(t, testOnlineSubject, h.pub.calls[0].subject)
	var online presence.DeviceOnline
	require.NoError(t, json.Unmarshal(h.pub.calls[0].data, &online))
	assert.Equal(t, testUserID, online.UserID)
	assert.Equal(t, testDeviceID, online.DeviceID)

	require.Len(t, h.dispatch.emitCalls, 1)
	body := marshalJSON(t, h.dispatch.emitCalls[0].payload)
	assert.Equal(t, event.AppStateAck, body["event"])
}

func TestAppState_EmptyDefaultsToForeground(t *testing.T) {
	h := newHarness(t)
	h.withSession(false)

	require.NoError(t, h.svc.Handle(context.Background(), testSocketID, Request{}))

	got, ok := h.sessions.Get(testSocketID)
	require.True(t, ok)
	assert.True(t, got.Active, "omitted appState → foreground → Active")
	require.Len(t, h.pub.calls, 1)
	assert.Equal(t, testOnlineSubject, h.pub.calls[0].subject)
	assert.Len(t, h.dispatch.emitCalls, 1)
}

func TestAppState_BackgroundPublishesOffline(t *testing.T) {
	h := newHarness(t)
	h.withSession(true)

	require.NoError(t, h.svc.Handle(context.Background(), testSocketID, Request{
		AppState: socketsession.AppStateBackground,
	}))

	got, ok := h.sessions.Get(testSocketID)
	require.True(t, ok)
	assert.False(t, got.Active)

	require.Len(t, h.pub.calls, 1)
	assert.Equal(t, testOfflineSubj, h.pub.calls[0].subject)
	var offline presence.DeviceOffline
	require.NoError(t, json.Unmarshal(h.pub.calls[0].data, &offline))
	assert.Equal(t, testUserID, offline.UserID)
	assert.Equal(t, testDeviceID, offline.DeviceID)
}

func TestAppState_IdempotentSkipsPublish(t *testing.T) {
	h := newHarness(t)
	h.withSession(true)

	require.NoError(t, h.svc.Handle(context.Background(), testSocketID, Request{
		AppState: socketsession.AppStateForeground,
	}))

	assert.Empty(t, h.pub.calls, "no transition → no presence publish")
	assert.Len(t, h.dispatch.emitCalls, 1, "ACK still emitted")
}

func TestAppState_InvalidEmitsBadRequest(t *testing.T) {
	h := newHarness(t)
	h.withSession(false)

	require.NoError(t, h.svc.Handle(context.Background(), testSocketID, Request{AppState: "idle"}))

	assert.Equal(t, []string{testSocketID}, h.errors.badRequestIDs)
	assert.Empty(t, h.pub.calls)
	assert.Empty(t, h.dispatch.emitCalls)
}

func TestAppState_MissingSessionIsNoop(t *testing.T) {
	h := newHarness(t)

	require.NoError(t, h.svc.Handle(context.Background(), testSocketID, Request{
		AppState: socketsession.AppStateForeground,
	}))
	assert.Empty(t, h.pub.calls)
	assert.Empty(t, h.dispatch.emitCalls)
}

func TestAppState_PublishErrorStillAcks(t *testing.T) {
	h := newHarness(t)
	h.pub.err = errors.New("nats down")
	h.withSession(false)

	require.NoError(t, h.svc.Handle(context.Background(), testSocketID, Request{
		AppState: socketsession.AppStateForeground,
	}))
	assert.Len(t, h.pub.calls, 1)
	assert.Len(t, h.dispatch.emitCalls, 1, "ACK must not depend on NATS")
}

func marshalJSON(t *testing.T, v any) map[string]any {
	t.Helper()
	raw, err := json.Marshal(v)
	require.NoError(t, err)
	var out map[string]any
	require.NoError(t, json.Unmarshal(raw, &out))
	return out
}
