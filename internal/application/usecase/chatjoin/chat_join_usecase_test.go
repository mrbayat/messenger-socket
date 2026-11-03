package chatjoin

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	presencesubscribersvc "socket-gateway-service/internal/application/service/presencesubscriber"
	"socket-gateway-service/internal/application/socketsession"
	"socket-gateway-service/internal/domain/chat"
	"socket-gateway-service/internal/domain/routing"
	"socket-gateway-service/internal/domain/userdevice"
)

// ---------------------------------------------------------------------------
// Hand-written fakes.
// ---------------------------------------------------------------------------

// stubDispatcher records EmitLocal / RouteToUsers calls. It satisfies the
// dispatcher.Dispatcher interface.
type stubDispatcher struct {
	mu             sync.Mutex
	emitCalls      []emitCall
	emitErr        error
	routeUsersArgs [][]string
}

type emitCall struct {
	socketID string
	payload  any
}

func (d *stubDispatcher) EmitLocal(_ context.Context, socketID string, payload any) error {
	d.mu.Lock()
	d.emitCalls = append(d.emitCalls, emitCall{socketID, payload})
	d.mu.Unlock()
	return d.emitErr
}
func (d *stubDispatcher) RouteToUser(context.Context, string, any) error { return nil }
func (d *stubDispatcher) RouteToUsers(_ context.Context, userIDs []string, _ any) error {
	d.mu.Lock()
	d.routeUsersArgs = append(d.routeUsersArgs, userIDs)
	d.mu.Unlock()
	return nil
}
func (d *stubDispatcher) RouteToDevice(context.Context, string, string, any) error { return nil }
func (d *stubDispatcher) Route(context.Context, routing.OutboundMessage) (routing.DeliveryOutcome, error) {
	return routing.DeliveryOutcome{}, nil
}

// stubAsync captures fire-and-forget closures. runInline controls whether the
// closure executes synchronously (so we can assert on its effects).
type stubAsync struct {
	mu        sync.Mutex
	runCount  int
	runInline bool
}

func (a *stubAsync) Run(fn func(ctx context.Context)) {
	a.mu.Lock()
	a.runCount++
	inline := a.runInline
	a.mu.Unlock()
	if inline {
		fn(context.Background())
	}
}

func (a *stubAsync) count() int {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.runCount
}

// stubErrors records which categorical error the responder was asked to emit.
type stubErrors struct {
	mu           sync.Mutex
	badRequest   int
	internal     int
	notFound     int
	accessDenied int
	tokenExpired int
	err          error
}

func (e *stubErrors) EmitBadRequest(context.Context, string) error {
	e.mu.Lock()
	e.badRequest++
	e.mu.Unlock()
	return e.err
}
func (e *stubErrors) EmitInternalError(context.Context, string) error {
	e.mu.Lock()
	e.internal++
	e.mu.Unlock()
	return e.err
}
func (e *stubErrors) EmitNotFound(context.Context, string) error {
	e.mu.Lock()
	e.notFound++
	e.mu.Unlock()
	return e.err
}
func (e *stubErrors) EmitAccessDenied(context.Context, string) error {
	e.mu.Lock()
	e.accessDenied++
	e.mu.Unlock()
	return e.err
}
func (e *stubErrors) EmitAccessTokenExpired(context.Context, string) error {
	e.mu.Lock()
	e.tokenExpired++
	e.mu.Unlock()
	return e.err
}

// stubPresence records presence subscription calls.
type stubPresence struct {
	mu             sync.Mutex
	subscribeCalls []subscribeCall
	subscribeErr   error
}

type subscribeCall struct {
	watchedUserID, subscriberDeviceID, subscriberUserID string
}

func (p *stubPresence) Subscribe(_ context.Context, watchedUserID, subscriberDeviceID, subscriberUserID string) error {
	p.mu.Lock()
	p.subscribeCalls = append(p.subscribeCalls, subscribeCall{watchedUserID, subscriberDeviceID, subscriberUserID})
	p.mu.Unlock()
	return p.subscribeErr
}
func (p *stubPresence) SubscribeGroup(context.Context, string, string) error   { return nil }
func (p *stubPresence) Unsubscribe(context.Context, string, string) error     { return nil }
func (p *stubPresence) UnsubscribeGroup(context.Context, string, string) error { return nil }
func (p *stubPresence) GroupSubscribers(context.Context, []string) (map[string][]string, error) {
	return nil, nil
}
func (p *stubPresence) Subscribers(context.Context, string) ([]presencesubscribersvc.Subscriber, error) {
	return nil, nil
}

// stubDevices provides a configurable device-list result. When calls is
// set, each query is recorded as "all:<user>" or "others:<user>:<excluded>".
type stubDevices struct {
	ids   []string
	err   error
	calls *[]string
}

func (s stubDevices) record(call string) {
	if s.calls != nil {
		*s.calls = append(*s.calls, call)
	}
}

func (s stubDevices) GetUserDeviceIDs(_ context.Context, userID string) ([]string, error) {
	s.record("all:" + userID)
	return s.ids, s.err
}
func (s stubDevices) GetOtherUserDeviceIDs(_ context.Context, userID, excludedDeviceID string) ([]string, error) {
	s.record("others:" + userID + ":" + excludedDeviceID)
	if s.err != nil {
		return nil, s.err
	}
	var out []string
	for _, id := range s.ids {
		if id != excludedDeviceID {
			out = append(out, id)
		}
	}
	return out, nil
}
func (s stubDevices) GetUserDevices(context.Context, string) ([]userdevice.UserDeviceInfo, error) {
	return nil, nil
}
func (s stubDevices) GetOtherUserDevices(context.Context, string, string) ([]userdevice.UserDeviceInfo, error) {
	return nil, nil
}
func (s stubDevices) EnsureUserDevicesCached(context.Context, string) {}

// stubPrivacy provides a configurable CanViewLastSeen result and records
// the (viewer, target) pairs it was asked about.
type stubPrivacy struct {
	mu      sync.Mutex
	allowed bool
	err     error
	calls   [][2]string
}

func (p *stubPrivacy) CanViewLastSeen(_ context.Context, viewerUserID, targetUserID string) (bool, error) {
	p.mu.Lock()
	p.calls = append(p.calls, [2]string{viewerUserID, targetUserID})
	p.mu.Unlock()
	return p.allowed, p.err
}
func (p *stubPrivacy) CanViewLastSeenMany(context.Context, string, []string) (map[string]bool, error) {
	return nil, errors.New("chatjoin must use CanViewLastSeen, not CanViewLastSeenMany")
}

// ---------------------------------------------------------------------------
// Test harness.
// ---------------------------------------------------------------------------

const (
	testSocketID = "sock-1"
	testUserID   = "user-1"
	testDeviceID = "device-1"
	testReceiver = "018f1234-5678-7890-abcd-ef1234567891"
	testChatID   = "cccccccccccccccccccc"
)

type harness struct {
	svc      *Service
	sessions socketsession.SocketSessionStore
	dispatch *stubDispatcher
	async    *stubAsync
	errs     *stubErrors
	presence *stubPresence
	privacy  *stubPrivacy
}

func newHarness(t *testing.T, devices stubDevices) *harness {
	t.Helper()
	sessions := socketsession.NewSocketSessionStore()
	dispatch := &stubDispatcher{}
	async := &stubAsync{}
	errs := &stubErrors{}
	presence := &stubPresence{}
	privacy := &stubPrivacy{}
	svc := NewService(presence, dispatch, async, errs, sessions, devices, privacy)
	return &harness{svc, sessions, dispatch, async, errs, presence, privacy}
}

func (h *harness) withSession() { h.withSessionOf(testUserID) }

func (h *harness) withSessionOf(userID string) {
	h.sessions.Set(testSocketID, socketsession.UserSessionData{
		UserID: userID, DeviceID: testDeviceID, Role: socketsession.RoleUserMobile,
		Platform: socketsession.PlatformAndroid,
	})
}

func validReq() Request {
	return Request{ChatID: testChatID, ChatType: chat.ChatTypeDirect, ReceiverID: testReceiver}
}

// ---------------------------------------------------------------------------
// Tests.
// ---------------------------------------------------------------------------

func TestChatJoin_MissingSessionIsSilentNoop(t *testing.T) {
	h := newHarness(t, stubDevices{ids: []string{"d1"}})
	// No session set for the socket.
	err := h.svc.Handle(context.Background(), testSocketID, validReq())
	require.NoError(t, err)
	assert.Empty(t, h.dispatch.emitCalls)
	assert.Equal(t, 0, h.errs.badRequest)
	assert.Equal(t, 0, h.async.count())
}

func TestChatJoin_InvalidRequestEmitsBadRequest(t *testing.T) {
	h := newHarness(t, stubDevices{})
	h.withSession()

	err := h.svc.Handle(context.Background(), testSocketID, Request{ChatID: "", ChatType: chat.ChatTypeDirect, ReceiverID: testReceiver})
	require.NoError(t, err)
	assert.Equal(t, 1, h.errs.badRequest)
	assert.Empty(t, h.dispatch.emitCalls, "no ack when validation fails")
	assert.Equal(t, 0, h.async.count())
}

func TestChatJoin_NonDirectChatTypeEmitsBadRequest(t *testing.T) {
	h := newHarness(t, stubDevices{})
	h.withSession()

	err := h.svc.Handle(context.Background(), testSocketID, Request{ChatID: testChatID, ChatType: chat.ChatTypeGroup, ReceiverID: testReceiver})
	require.NoError(t, err)
	assert.Equal(t, 1, h.errs.badRequest)
	assert.Empty(t, h.dispatch.emitCalls)
}

func TestChatJoin_SuccessEmitsAckWithDevices(t *testing.T) {
	h := newHarness(t, stubDevices{ids: []string{"da", "db"}})
	h.withSession()

	err := h.svc.Handle(context.Background(), testSocketID, validReq())
	require.NoError(t, err)

	require.Len(t, h.dispatch.emitCalls, 1)
	assert.Equal(t, testSocketID, h.dispatch.emitCalls[0].socketID)

	// Inspect the emitted ack payload via JSON round-trip.
	body := marshalJSON(t, h.dispatch.emitCalls[0].payload)
	assert.Equal(t, "CHAT_JOIN_ACK", body["event"])
	assert.Equal(t, "success", body["status"])
	data := body["data"].(map[string]any)
	assert.Equal(t, testChatID, data["chatId"])
	assert.Equal(t, testReceiver, data["userId"])
	assert.Equal(t, "DIRECT", data["chatType"])
	assert.ElementsMatch(t, []any{"da", "db"}, data["devices"])
}

func TestChatJoin_OtherUserListsAllReceiverDevices(t *testing.T) {
	var calls []string
	h := newHarness(t, stubDevices{ids: []string{"da", testDeviceID}, calls: &calls})
	h.withSession()

	require.NoError(t, h.svc.Handle(context.Background(), testSocketID, validReq()))
	assert.Equal(t, []string{"all:" + testReceiver}, calls)
	data := marshalJSON(t, h.dispatch.emitCalls[0].payload)["data"].(map[string]any)
	assert.ElementsMatch(t, []any{"da", testDeviceID}, data["devices"])
}

func TestChatJoin_SelfChatExcludesRequestingDevice(t *testing.T) {
	var calls []string
	h := newHarness(t, stubDevices{ids: []string{testDeviceID, "tablet", "web"}, calls: &calls})
	h.withSessionOf(testReceiver) // joins their own chat

	require.NoError(t, h.svc.Handle(context.Background(), testSocketID, validReq()))
	assert.Equal(t, []string{"others:" + testReceiver + ":" + testDeviceID}, calls, "never the unfiltered query")
	data := marshalJSON(t, h.dispatch.emitCalls[0].payload)["data"].(map[string]any)
	assert.Equal(t, testReceiver, data["userId"])
	assert.ElementsMatch(t, []any{"tablet", "web"}, data["devices"])
}

func TestChatJoin_SelfChatCanAlwaysViewLastSeen(t *testing.T) {
	h := newHarness(t, stubDevices{ids: []string{"tablet"}})
	h.privacy.err = errors.New("must not be asked") // would degrade to false
	h.withSessionOf(testReceiver)                   // joins their own chat

	require.NoError(t, h.svc.Handle(context.Background(), testSocketID, validReq()))
	assert.Empty(t, h.privacy.calls, "no privacy lookup for oneself")
	data := marshalJSON(t, h.dispatch.emitCalls[0].payload)["data"].(map[string]any)
	assert.Equal(t, true, data["canViewLastSeen"])
}

func TestChatJoin_SelfChatOnlyDeviceAcksEmptyList(t *testing.T) {
	h := newHarness(t, stubDevices{ids: []string{testDeviceID}})
	h.withSessionOf(testReceiver) // joins their own chat

	require.NoError(t, h.svc.Handle(context.Background(), testSocketID, validReq()))
	data := marshalJSON(t, h.dispatch.emitCalls[0].payload)["data"].(map[string]any)
	assert.Equal(t, []any{}, data["devices"])
}

func TestChatJoin_SelfChatDeviceFetchErrorDegradesToEmpty(t *testing.T) {
	h := newHarness(t, stubDevices{ids: []string{"tablet"}, err: errors.New("redis down")})
	h.withSessionOf(testReceiver) // joins their own chat

	require.NoError(t, h.svc.Handle(context.Background(), testSocketID, validReq()))
	require.Len(t, h.dispatch.emitCalls, 1)
	data := marshalJSON(t, h.dispatch.emitCalls[0].payload)["data"].(map[string]any)
	assert.Equal(t, []any{}, data["devices"])
}

func TestChatJoin_SchedulesPresenceSubscribe(t *testing.T) {
	h := newHarness(t, stubDevices{ids: []string{"da"}})
	h.async.runInline = true // execute the fire-and-forget closure synchronously
	h.withSession()

	require.NoError(t, h.svc.Handle(context.Background(), testSocketID, validReq()))
	assert.Equal(t, 1, h.async.count())

	require.Len(t, h.presence.subscribeCalls, 1)
	c := h.presence.subscribeCalls[0]
	assert.Equal(t, testReceiver, c.watchedUserID)
	assert.Equal(t, testDeviceID, c.subscriberDeviceID)
	assert.Equal(t, testUserID, c.subscriberUserID)
}

func TestChatJoin_DeviceFetchErrorDegradesToEmpty(t *testing.T) {
	h := newHarness(t, stubDevices{err: errors.New("redis down")})
	h.withSession()

	require.NoError(t, h.svc.Handle(context.Background(), testSocketID, validReq()))
	require.Len(t, h.dispatch.emitCalls, 1)

	data := marshalJSON(t, h.dispatch.emitCalls[0].payload)["data"].(map[string]any)
	assert.Equal(t, []any{}, data["devices"], "device fetch failure degrades to empty list, ack still sent")
}

func TestChatJoin_NilDevicesNormalisedToEmptyArray(t *testing.T) {
	h := newHarness(t, stubDevices{ids: nil})
	h.withSession()

	require.NoError(t, h.svc.Handle(context.Background(), testSocketID, validReq()))
	data := marshalJSON(t, h.dispatch.emitCalls[0].payload)["data"].(map[string]any)
	assert.Equal(t, []any{}, data["devices"])
}

func TestChatJoin_CanViewLastSeenAllowed(t *testing.T) {
	h := newHarness(t, stubDevices{ids: []string{"da"}})
	h.privacy.allowed = true
	h.withSession()

	require.NoError(t, h.svc.Handle(context.Background(), testSocketID, validReq()))

	require.Len(t, h.privacy.calls, 1)
	assert.Equal(t, [2]string{testUserID, testReceiver}, h.privacy.calls[0], "viewer is the requester, target is the receiver")
	data := marshalJSON(t, h.dispatch.emitCalls[0].payload)["data"].(map[string]any)
	assert.Equal(t, true, data["canViewLastSeen"])
}

func TestChatJoin_CanViewLastSeenDenied(t *testing.T) {
	h := newHarness(t, stubDevices{ids: []string{"da"}})
	h.withSession()

	require.NoError(t, h.svc.Handle(context.Background(), testSocketID, validReq()))
	data := marshalJSON(t, h.dispatch.emitCalls[0].payload)["data"].(map[string]any)
	assert.Equal(t, false, data["canViewLastSeen"])
}

func TestChatJoin_PrivacyErrorDegradesToFalse(t *testing.T) {
	h := newHarness(t, stubDevices{ids: []string{"da"}})
	h.privacy.allowed = true
	h.privacy.err = errors.New("grpc down")
	h.withSession()

	require.NoError(t, h.svc.Handle(context.Background(), testSocketID, validReq()))
	require.Len(t, h.dispatch.emitCalls, 1, "privacy failure must not fail the ack")
	data := marshalJSON(t, h.dispatch.emitCalls[0].payload)["data"].(map[string]any)
	assert.Equal(t, false, data["canViewLastSeen"], "privacy lookup failure fails closed")
	assert.ElementsMatch(t, []any{"da"}, data["devices"])
}

func TestChatJoin_InvalidRequestSkipsPrivacyCheck(t *testing.T) {
	h := newHarness(t, stubDevices{})
	h.withSession()

	require.NoError(t, h.svc.Handle(context.Background(), testSocketID, Request{ChatID: "", ChatType: chat.ChatTypeDirect, ReceiverID: testReceiver}))
	assert.Empty(t, h.privacy.calls)
}

func TestChatJoin_EmitErrorPropagatesAndSkipsAsync(t *testing.T) {
	h := newHarness(t, stubDevices{ids: []string{"da"}})
	h.dispatch.emitErr = errors.New("emit boom")
	h.withSession()

	err := h.svc.Handle(context.Background(), testSocketID, validReq())
	require.Error(t, err)
	assert.Equal(t, 0, h.async.count(), "presence subscribe not scheduled when ack fails")
}

// marshalJSON round-trips any into a generic map for assertions.
func marshalJSON(t *testing.T, v any) map[string]any {
	t.Helper()
	raw, err := json.Marshal(v)
	require.NoError(t, err)
	var out map[string]any
	require.NoError(t, json.Unmarshal(raw, &out))
	return out
}
