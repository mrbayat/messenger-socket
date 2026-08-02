package disconnect

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"socket-gateway-service/internal/application/socketsession"
	"socket-gateway-service/internal/domain/presence"
	"socket-gateway-service/internal/domain/routing"
)

// ---------------------------------------------------------------------------
// Hand-written fakes.
// ---------------------------------------------------------------------------

type stubDeregistrar struct {
	mu    sync.Mutex
	calls []routing.SocketID
}

func (d *stubDeregistrar) Handle(_ context.Context, id routing.SocketID) {
	d.mu.Lock()
	d.calls = append(d.calls, id)
	d.mu.Unlock()
}

type stubAsync struct {
	mu       sync.Mutex
	runCount int
}

func (a *stubAsync) Run(func(ctx context.Context)) {
	a.mu.Lock()
	a.runCount++
	a.mu.Unlock()
}

func (a *stubAsync) count() int {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.runCount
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

type removeCall struct{ userID, deviceID string }

type stubOnlineDevices struct {
	mu          sync.Mutex
	removeCalls []removeCall
	removeErr   error
}

func (s *stubOnlineDevices) AddDevice(context.Context, string, string) error { return nil }
func (s *stubOnlineDevices) RemoveDevice(_ context.Context, userID, deviceID string) error {
	s.mu.Lock()
	s.removeCalls = append(s.removeCalls, removeCall{userID, deviceID})
	s.mu.Unlock()
	return s.removeErr
}
func (s *stubOnlineDevices) GetDevices(context.Context, string) ([]string, error) { return nil, nil }
func (s *stubOnlineDevices) IsOnline(context.Context, string) (bool, error)       { return false, nil }
func (s *stubOnlineDevices) CountDevices(context.Context, string) (int64, error)  { return 0, nil }

type stubAdminDevices struct {
	mu           sync.Mutex
	untrackCalls []string
	untrackErr   error
}

func (s *stubAdminDevices) Track(context.Context, string, string) error { return nil }
func (s *stubAdminDevices) Untrack(_ context.Context, userID string) error {
	s.mu.Lock()
	s.untrackCalls = append(s.untrackCalls, userID)
	s.mu.Unlock()
	return s.untrackErr
}
func (s *stubAdminDevices) GetPrimaryDevice(context.Context, string) (string, bool, error) {
	return "", false, nil
}

const (
	testSocketID = "sock-1"
	testUserID   = "user-1"
	testDeviceID = "device-1"
	testSubject  = "device.offline"
)

type harness struct {
	svc      *Service
	sessions socketsession.SocketSessionStore
	dereg    *stubDeregistrar
	async    *stubAsync
	pub      *stubPublisher
	online   *stubOnlineDevices
	admin    *stubAdminDevices
}

func newHarness(t *testing.T) *harness {
	t.Helper()
	sessions := socketsession.NewSocketSessionStore()
	dereg := &stubDeregistrar{}
	async := &stubAsync{}
	pub := &stubPublisher{}
	online := &stubOnlineDevices{}
	admin := &stubAdminDevices{}
	// checkpoint is nil: the async stub never executes the submitted closure,
	// so the nil *devicecheckpoint.Service is never dereferenced.
	svc := NewService(sessions, dereg, async, pub, DeviceOfflineSubject(testSubject), nil, online, admin)
	return &harness{svc, sessions, dereg, async, pub, online, admin}
}

func (h *harness) withSession(role string) {
	h.sessions.Set(testSocketID, socketsession.UserSessionData{
		UserID: testUserID, DeviceID: testDeviceID, Role: role,
		Platform: socketsession.PlatformAndroid,
	})
}

// ---------------------------------------------------------------------------
// Tests.
// ---------------------------------------------------------------------------

func TestDisconnect_EmptySocketIDIsNoop(t *testing.T) {
	h := newHarness(t)
	h.svc.Handle("")
	assert.Empty(t, h.dereg.calls)
	assert.Empty(t, h.pub.calls)
	assert.Empty(t, h.online.removeCalls)
}

func TestDisconnect_MissingSessionIsNoop(t *testing.T) {
	h := newHarness(t)
	// no session
	h.svc.Handle(testSocketID)
	assert.Empty(t, h.dereg.calls, "no deregister for an unauthenticated disconnect")
	assert.Empty(t, h.pub.calls)
	assert.Empty(t, h.online.removeCalls)
	assert.Equal(t, 0, h.async.count())
}

func TestDisconnect_MobileSuccessFullCleanup(t *testing.T) {
	h := newHarness(t)
	h.withSession(socketsession.RoleUserMobile)

	h.svc.Handle(testSocketID)

	// Online-device prune.
	require.Len(t, h.online.removeCalls, 1)
	assert.Equal(t, removeCall{testUserID, testDeviceID}, h.online.removeCalls[0])

	// Admin untrack (mobile role gates it).
	assert.Equal(t, []string{testUserID}, h.admin.untrackCalls)

	// Directed-routing deregister.
	assert.Equal(t, []routing.SocketID{testSocketID}, h.dereg.calls)

	// Checkpoint scheduled on the async pool.
	assert.Equal(t, 1, h.async.count())

	// NATS device-offline published with identity payload.
	require.Len(t, h.pub.calls, 1)
	assert.Equal(t, testSubject, h.pub.calls[0].subject)
	var off presence.DeviceOffline
	require.NoError(t, json.Unmarshal(h.pub.calls[0].data, &off))
	assert.Equal(t, testUserID, off.UserID)
	assert.Equal(t, testDeviceID, off.DeviceID)
}

func TestDisconnect_NonMobileSkipsAdminUntrack(t *testing.T) {
	h := newHarness(t)
	h.withSession(socketsession.RoleUserWeb)

	h.svc.Handle(testSocketID)

	assert.Empty(t, h.admin.untrackCalls, "web session issues no admin untrack")
	// The rest of cleanup still runs.
	assert.Len(t, h.online.removeCalls, 1)
	assert.Equal(t, []routing.SocketID{testSocketID}, h.dereg.calls)
	assert.Len(t, h.pub.calls, 1)
}

func TestDisconnect_RemoveDeviceErrorContinuesCleanup(t *testing.T) {
	h := newHarness(t)
	h.online.removeErr = errors.New("redis down")
	h.withSession(socketsession.RoleUserMobile)

	h.svc.Handle(testSocketID)

	// Best-effort: a RemoveDevice failure must not abort deregister/publish.
	assert.Equal(t, []routing.SocketID{testSocketID}, h.dereg.calls)
	assert.Len(t, h.pub.calls, 1)
}

func TestDisconnect_AdminUntrackErrorContinuesCleanup(t *testing.T) {
	h := newHarness(t)
	h.admin.untrackErr = errors.New("redis down")
	h.withSession(socketsession.RoleUserMobile)

	h.svc.Handle(testSocketID)

	assert.Equal(t, []routing.SocketID{testSocketID}, h.dereg.calls)
	assert.Len(t, h.pub.calls, 1)
}

func TestDisconnect_PublishErrorSwallowed(t *testing.T) {
	h := newHarness(t)
	h.pub.err = errors.New("nats down")
	h.withSession(socketsession.RoleUserMobile)

	assert.NotPanics(t, func() { h.svc.Handle(testSocketID) })
	assert.Len(t, h.pub.calls, 1)
	assert.Equal(t, []routing.SocketID{testSocketID}, h.dereg.calls)
}
