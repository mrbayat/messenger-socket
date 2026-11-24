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
	pub      *stubPublisher
}

func newHarness(t *testing.T) *harness {
	t.Helper()
	sessions := socketsession.NewSocketSessionStore()
	dereg := &stubDeregistrar{}
	pub := &stubPublisher{}
	svc := NewService(sessions, dereg, pub, DeviceOfflineSubject(testSubject))
	return &harness{svc, sessions, dereg, pub}
}

func (h *harness) withSession(role string) {
	h.sessions.Set(testSocketID, socketsession.UserSessionData{
		UserID: testUserID, DeviceID: testDeviceID, Role: role,
		Platform: socketsession.PlatformAndroid,
		Active:   true,
	})
}

func (h *harness) withInactiveSession(role string) {
	h.sessions.Set(testSocketID, socketsession.UserSessionData{
		UserID: testUserID, DeviceID: testDeviceID, Role: role,
		Platform: socketsession.PlatformAndroid,
		Active:   false,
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
}

func TestDisconnect_MissingSessionIsNoop(t *testing.T) {
	h := newHarness(t)
	// no session
	h.svc.Handle(testSocketID)
	assert.Empty(t, h.dereg.calls, "no deregister for an unauthenticated disconnect")
	assert.Empty(t, h.pub.calls)
}

func TestDisconnect_MobileSuccessFullCleanup(t *testing.T) {
	h := newHarness(t)
	h.withSession(socketsession.RoleUserMobile)

	h.svc.Handle(testSocketID)

	// Directed-routing deregister.
	assert.Equal(t, []routing.SocketID{testSocketID}, h.dereg.calls)

	// NATS device-offline published with identity payload.
	require.Len(t, h.pub.calls, 1)
	assert.Equal(t, testSubject, h.pub.calls[0].subject)
	var off presence.DeviceOffline
	require.NoError(t, json.Unmarshal(h.pub.calls[0].data, &off))
	assert.Equal(t, testUserID, off.UserID)
	assert.Equal(t, testDeviceID, off.DeviceID)
	assert.Equal(t, socketsession.PlatformAndroid, off.Platform)
}

func TestDisconnect_WebCleanup(t *testing.T) {
	h := newHarness(t)
	h.withSession(socketsession.RoleUserWeb)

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

func TestDisconnect_InactiveSkipsPresenceOffline(t *testing.T) {
	h := newHarness(t)
	h.withInactiveSession(socketsession.RoleUserMobile)

	h.svc.Handle(testSocketID)

	assert.Equal(t, []routing.SocketID{testSocketID}, h.dereg.calls, "routing cleanup still runs")
	assert.Empty(t, h.pub.calls, "never-online background socket must not emit offline")
}
