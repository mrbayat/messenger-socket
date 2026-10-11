package userpresenceupdate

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
func (d *stubDispatcher) RouteToUser(context.Context, string, any) error           { return nil }
func (d *stubDispatcher) RouteToUsers(context.Context, []string, any) error        { return nil }
func (d *stubDispatcher) RouteToDevice(context.Context, string, string, any) error { return nil }
func (d *stubDispatcher) Route(context.Context, routing.OutboundMessage) (routing.DeliveryOutcome, error) {
	return routing.DeliveryOutcome{}, nil
}

type resolveCall struct {
	viewer string
	target string
}

type stubResolver struct {
	mu           sync.Mutex
	resolveCalls []resolveCall
	resolved     presence.ResolvedPresence
	resolveErr   error
}

func (r *stubResolver) Resolve(_ context.Context, viewer, target string) (presence.ResolvedPresence, error) {
	r.mu.Lock()
	r.resolveCalls = append(r.resolveCalls, resolveCall{viewer, target})
	r.mu.Unlock()
	return r.resolved, r.resolveErr
}
func (r *stubResolver) ResolveMany(context.Context, string, []string) (map[string]presence.ResolvedPresence, error) {
	return nil, nil
}

type stubErrors struct {
	mu         sync.Mutex
	badRequest int
	internal   int
}

func (e *stubErrors) EmitBadRequest(context.Context, string) error {
	e.mu.Lock()
	e.badRequest++
	e.mu.Unlock()
	return nil
}
func (e *stubErrors) EmitInternalError(context.Context, string) error {
	e.mu.Lock()
	e.internal++
	e.mu.Unlock()
	return nil
}
func (e *stubErrors) EmitNotFound(context.Context, string) error           { return nil }
func (e *stubErrors) EmitAccessDenied(context.Context, string) error       { return nil }
func (e *stubErrors) EmitAccessTokenExpired(context.Context, string) error { return nil }

const (
	testSocketID = "sock-1"
	testUserID   = "018f1234-5678-7890-abcd-ef1234567891"
	testTarget   = "018f1234-5678-7890-abcd-ef1234567892"
)

type harness struct {
	svc      *Service
	sessions socketsession.SocketSessionStore
	dispatch *stubDispatcher
	resolver *stubResolver
	errs     *stubErrors
}

func newHarness(t *testing.T) *harness {
	t.Helper()
	sessions := socketsession.NewSocketSessionStore()
	dispatch := &stubDispatcher{}
	resolver := &stubResolver{}
	errs := &stubErrors{}
	svc := NewService(resolver, dispatch, errs, sessions)
	return &harness{svc, sessions, dispatch, resolver, errs}
}

func (h *harness) withSession() {
	h.sessions.Set(testSocketID, socketsession.UserSessionData{
		UserID: testUserID, DeviceID: "device-1", Role: socketsession.RoleUserMobile,
		Platform: socketsession.PlatformAndroid,
	})
}

// ---------------------------------------------------------------------------
// Tests.
// ---------------------------------------------------------------------------

func TestPresenceUpdate_MissingSessionIsNoop(t *testing.T) {
	h := newHarness(t)
	err := h.svc.Handle(context.Background(), testSocketID, Request{UserID: testTarget})
	require.NoError(t, err)
	assert.Empty(t, h.dispatch.emitCalls)
	assert.Equal(t, 0, h.errs.badRequest)
}

func TestPresenceUpdate_InvalidRequestEmitsBadRequest(t *testing.T) {
	h := newHarness(t)
	h.withSession()

	for _, req := range []Request{{UserID: ""}, {UserID: "not-a-uuid"}} {
		err := h.svc.Handle(context.Background(), testSocketID, req)
		require.NoError(t, err)
	}
	assert.Equal(t, 2, h.errs.badRequest)
	assert.Empty(t, h.resolver.resolveCalls, "resolver not reached on invalid input")
	assert.Empty(t, h.dispatch.emitCalls)
}

func TestPresenceUpdate_ResolverErrorEmitsInternalError(t *testing.T) {
	h := newHarness(t)
	h.resolver.resolveErr = errors.New("grpc down")
	h.withSession()

	err := h.svc.Handle(context.Background(), testSocketID, Request{UserID: testTarget})
	require.NoError(t, err)
	assert.Equal(t, 1, h.errs.internal)
	assert.Empty(t, h.dispatch.emitCalls)
}

func TestPresenceUpdate_SuccessEmitsResolvedView(t *testing.T) {
	h := newHarness(t)
	status := presence.PresenceStatusOnline
	h.resolver.resolved = presence.ResolvedPresence{Status: &status, LastSeenAt: 123, OnlineDevices: 2}
	h.withSession()

	err := h.svc.Handle(context.Background(), testSocketID, Request{UserID: testTarget})
	require.NoError(t, err)

	// Resolve uses the authenticated requester as viewer, req.UserID as target.
	require.Len(t, h.resolver.resolveCalls, 1)
	assert.Equal(t, resolveCall{testUserID, testTarget}, h.resolver.resolveCalls[0])

	require.Len(t, h.dispatch.emitCalls, 1)
	assert.Equal(t, testSocketID, h.dispatch.emitCalls[0].socketID)
	body := marshalJSON(t, h.dispatch.emitCalls[0].payload)
	assert.Equal(t, event.UserPresenceUpdate, body["event"])
	data := body["data"].(map[string]any)
	assert.Equal(t, testTarget, data["userId"])
	pres := data["presence"].(map[string]any)
	assert.Equal(t, "ONLINE", pres["status"])
	assert.Equal(t, float64(123), pres["lastSeenAt"])
	assert.Equal(t, float64(2), pres["onlineDevices"])
}

func TestPresenceUpdate_SelfIsOnlineWithoutResolving(t *testing.T) {
	h := newHarness(t)
	h.resolver.resolveErr = errors.New("must not be asked") // would emit INTERNAL_SERVER_ERROR
	h.withSession()

	err := h.svc.Handle(context.Background(), testSocketID, Request{UserID: testUserID})
	require.NoError(t, err)

	assert.Empty(t, h.resolver.resolveCalls, "no resolver call for oneself")
	assert.Equal(t, 0, h.errs.internal)
	require.Len(t, h.dispatch.emitCalls, 1)
	data := marshalJSON(t, h.dispatch.emitCalls[0].payload)["data"].(map[string]any)
	assert.Equal(t, testUserID, data["userId"])
	assert.Equal(t, "ONLINE", data["presence"].(map[string]any)["status"])
}

func marshalJSON(t *testing.T, v any) map[string]any {
	t.Helper()
	raw, err := json.Marshal(v)
	require.NoError(t, err)
	var out map[string]any
	require.NoError(t, json.Unmarshal(raw, &out))
	return out
}
