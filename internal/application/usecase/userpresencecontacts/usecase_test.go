package userpresencecontacts

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"socket-gateway-service/internal/application/service/userpresencecontactsvalidator"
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

type resolveManyCall struct {
	viewer  string
	targets []string
}

type stubResolver struct {
	mu       sync.Mutex
	calls    []resolveManyCall
	resolved map[string]presence.ResolvedPresence
	err      error
}

func (r *stubResolver) Resolve(context.Context, string, string) (presence.ResolvedPresence, error) {
	return presence.ResolvedPresence{}, nil
}
func (r *stubResolver) ResolveMany(_ context.Context, viewer string, targets []string) (map[string]presence.ResolvedPresence, error) {
	r.mu.Lock()
	r.calls = append(r.calls, resolveManyCall{viewer, targets})
	r.mu.Unlock()
	return r.resolved, r.err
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
	testUserID   = "requester-1"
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

func uuidv7(t *testing.T) string {
	t.Helper()
	id, err := uuid.NewV7()
	require.NoError(t, err)
	return id.String()
}

// ---------------------------------------------------------------------------
// Tests.
// ---------------------------------------------------------------------------

func TestPresenceContacts_MissingSessionIsNoop(t *testing.T) {
	h := newHarness(t)
	err := h.svc.Handle(context.Background(), testSocketID, Request{UserIDs: []string{uuidv7(t)}})
	require.NoError(t, err)
	assert.Empty(t, h.dispatch.emitCalls)
	assert.Empty(t, h.resolver.calls)
}

func TestPresenceContacts_EmptyListEmitsBadRequest(t *testing.T) {
	h := newHarness(t)
	h.withSession()

	err := h.svc.Handle(context.Background(), testSocketID, Request{UserIDs: nil})
	require.NoError(t, err)
	assert.Equal(t, 1, h.errs.badRequest)
	assert.Empty(t, h.resolver.calls)
}

func TestPresenceContacts_NonUUIDEmitsBadRequest(t *testing.T) {
	h := newHarness(t)
	h.withSession()

	err := h.svc.Handle(context.Background(), testSocketID, Request{UserIDs: []string{"not-a-uuid"}})
	require.NoError(t, err)
	assert.Equal(t, 1, h.errs.badRequest)
}

func TestPresenceContacts_TooManyEmitsBadRequest(t *testing.T) {
	h := newHarness(t)
	h.withSession()

	ids := make([]string, userpresencecontactsvalidator.MaxUserIDs+1)
	for i := range ids {
		ids[i] = uuidv7(t)
	}
	err := h.svc.Handle(context.Background(), testSocketID, Request{UserIDs: ids})
	require.NoError(t, err)
	assert.Equal(t, 1, h.errs.badRequest)
}

func TestPresenceContacts_ResolverErrorEmitsInternalError(t *testing.T) {
	h := newHarness(t)
	h.resolver.err = errors.New("grpc down")
	h.withSession()

	err := h.svc.Handle(context.Background(), testSocketID, Request{UserIDs: []string{uuidv7(t)}})
	require.NoError(t, err)
	assert.Equal(t, 1, h.errs.internal)
	assert.Empty(t, h.dispatch.emitCalls)
}

func TestPresenceContacts_SuccessPreservesOrderAndFillsHidden(t *testing.T) {
	h := newHarness(t)
	h.withSession()

	id1 := uuidv7(t)
	id2 := uuidv7(t)
	online := presence.PresenceStatusOnline
	h.resolver.resolved = map[string]presence.ResolvedPresence{
		id1: {Status: &online, LastSeenAt: 42, OnlineDevices: 1},
		// id2 intentionally absent -> hidden shape (zero value).
	}

	err := h.svc.Handle(context.Background(), testSocketID, Request{UserIDs: []string{id1, id2}})
	require.NoError(t, err)

	require.Len(t, h.resolver.calls, 1)
	assert.Equal(t, testUserID, h.resolver.calls[0].viewer)
	assert.Equal(t, []string{id1, id2}, h.resolver.calls[0].targets)

	require.Len(t, h.dispatch.emitCalls, 1)
	body := marshalJSON(t, h.dispatch.emitCalls[0].payload)
	assert.Equal(t, event.UserPresenceContactsAck, body["event"])
	data := body["data"].(map[string]any)
	presences := data["presences"].([]any)
	require.Len(t, presences, 2)

	// Inbound order preserved.
	first := presences[0].(map[string]any)
	second := presences[1].(map[string]any)
	assert.Equal(t, id1, first["userId"])
	assert.Equal(t, id2, second["userId"])

	// id1 resolved online; id2 folded to hidden shape (status null).
	assert.Equal(t, "ONLINE", first["presence"].(map[string]any)["status"])
	assert.Nil(t, second["presence"].(map[string]any)["status"])
}

func marshalJSON(t *testing.T, v any) map[string]any {
	t.Helper()
	raw, err := json.Marshal(v)
	require.NoError(t, err)
	var out map[string]any
	require.NoError(t, json.Unmarshal(raw, &out))
	return out
}
