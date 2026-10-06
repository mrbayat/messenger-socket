package usersynccontacts_test

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"socket-gateway-service/internal/application/port"
	"socket-gateway-service/internal/application/service/eventdispatcher"
	"socket-gateway-service/internal/application/service/usersynccontacts"
	"socket-gateway-service/internal/domain/deviceevent"
	"socket-gateway-service/internal/domain/deviceeventstore"
	"socket-gateway-service/internal/domain/messaging"
	"socket-gateway-service/internal/domain/routing"
	"socket-gateway-service/internal/domain/userdevice"
)

type route struct {
	userID, deviceID string
	wire             map[string]any
}

type fakeRouter struct {
	mu     sync.Mutex
	routes []route
}

func (f *fakeRouter) EmitLocal(context.Context, string, any) error      { return nil }
func (f *fakeRouter) RouteToUser(context.Context, string, any) error    { return nil }
func (f *fakeRouter) RouteToUsers(context.Context, []string, any) error { return nil }
func (f *fakeRouter) Route(context.Context, routing.OutboundMessage) (routing.DeliveryOutcome, error) {
	return routing.DeliveryOutcome{}, nil
}
func (f *fakeRouter) RouteToDevice(_ context.Context, userID, deviceID string, payload any) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.routes = append(f.routes, route{userID: userID, deviceID: deviceID, wire: toMap(payload)})
	return nil
}

// byDevice indexes routes by deviceID.
func (f *fakeRouter) byDevice() map[string]route {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make(map[string]route, len(f.routes))
	for _, r := range f.routes {
		out[r.deviceID] = r
	}
	return out
}

type fakeStore struct {
	calls   int
	entries []deviceeventstore.AppendEntry
	err     error
	respond func([]deviceeventstore.AppendEntry) []deviceeventstore.AppendedEvent
}

func (s *fakeStore) LoadBatch(context.Context, string, int64) (port.LoadBatchResult, error) {
	return port.LoadBatchResult{}, errors.New("not used")
}

func (s *fakeStore) AppendBatch(_ context.Context, entries []deviceeventstore.AppendEntry) ([]deviceeventstore.AppendedEvent, error) {
	s.calls++
	s.entries = append([]deviceeventstore.AppendEntry(nil), entries...)
	if s.err != nil {
		return nil, s.err
	}
	if s.respond != nil {
		return s.respond(entries), nil
	}
	out := make([]deviceeventstore.AppendedEvent, len(entries))
	for i, e := range entries {
		out[i] = deviceeventstore.AppendedEvent{DeviceID: e.DeviceID, DeviceSeq: int64(100 + i)}
	}
	return out, nil
}

type stubDevices struct {
	ids         []string
	err         error
	gotUser     string
	gotExcluded string
}

func (s *stubDevices) GetUserDeviceIDs(context.Context, string) ([]string, error) {
	return nil, errors.New("must use GetOtherUserDeviceIDs")
}
func (s *stubDevices) GetOtherUserDeviceIDs(_ context.Context, userID, excluded string) ([]string, error) {
	s.gotUser, s.gotExcluded = userID, excluded
	return s.ids, s.err
}
func (s *stubDevices) GetUserDevices(context.Context, string) ([]userdevice.UserDeviceInfo, error) {
	return nil, nil
}
func (s *stubDevices) GetOtherUserDevices(context.Context, string, string) ([]userdevice.UserDeviceInfo, error) {
	return nil, nil
}
func (s *stubDevices) EnsureUserDevicesCached(context.Context, string) {}

func toMap(v any) map[string]any {
	b, err := json.Marshal(v)
	if err != nil {
		panic(err)
	}
	var m map[string]any
	if err := json.Unmarshal(b, &m); err != nil {
		panic(err)
	}
	return m
}

func keys(m map[string]any) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	return out
}

func newService(store *fakeStore, devs *stubDevices) (*usersynccontacts.Service, *fakeRouter) {
	router := &fakeRouter{}
	ed := eventdispatcher.NewService(router)
	return usersynccontacts.NewService(store, ed, devs), router
}

func contacts() []messaging.ContactData {
	return []messaging.ContactData{
		{ContactUserID: "c1", DirectChatID: "chat1", ContactPhone: "+1", ContactDisplayName: "Ada"},
		{ContactUserID: "c2", DirectChatID: "chat2", ContactPhone: "+2", ContactDisplayName: "Bob"},
	}
}

func update(deviceID string) messaging.UserContactsUpdatedData {
	return messaging.UserContactsUpdatedData{
		UserID:         "u1",
		DeviceID:       deviceID,
		NewContacts:    contacts(),
		RemoveContacts: []string{"c9", "c8"},
		ChangeType:     "sync",
	}
}

func wantContacts() []deviceevent.UserSyncContact {
	return []deviceevent.UserSyncContact{
		{ContactUserID: "c1", DirectChatID: "chat1", ContactPhone: "+1", ContactDisplayName: "Ada"},
		{ContactUserID: "c2", DirectChatID: "chat2", ContactPhone: "+2", ContactDisplayName: "Bob"},
	}
}

func TestFanOut_OneAppendBatch_EventTypeEmptyKeysAndUser(t *testing.T) {
	store := &fakeStore{}
	devs := &stubDevices{ids: []string{"dev-a", "dev-b"}}
	svc, _ := newService(store, devs)

	require.NoError(t, svc.FanOut(context.Background(), update("dev-origin")))

	assert.Equal(t, "u1", devs.gotUser)
	assert.Equal(t, "dev-origin", devs.gotExcluded, "originating device is excluded by the query")
	require.Equal(t, 1, store.calls)
	require.Len(t, store.entries, 2)
	for i, device := range []string{"dev-a", "dev-b"} {
		e := store.entries[i]
		assert.Equal(t, device, e.DeviceID)
		assert.Equal(t, "u1", e.UserID)
		assert.Equal(t, "user:sync:contacts", e.EventType)
		assert.Empty(t, e.IdempotencyKey, "contacts sync never sends an idempotency key")
	}
}

func TestFanOut_EveryEntryCarriesTheSameContacts(t *testing.T) {
	store := &fakeStore{}
	svc, _ := newService(store, &stubDevices{ids: []string{"dev-a", "dev-b", "dev-c"}})

	require.NoError(t, svc.FanOut(context.Background(), update("dev-origin")))

	require.Len(t, store.entries, 3)
	for _, e := range store.entries {
		assert.JSONEq(t, string(store.entries[0].Payload), string(e.Payload))
		var raw map[string]any
		require.NoError(t, json.Unmarshal(e.Payload, &raw))
		assert.ElementsMatch(t, []string{"changeType", "contacts", "removeContacts"}, keys(raw))
		var p deviceevent.UserSyncContactsPayload
		require.NoError(t, json.Unmarshal(e.Payload, &p))
		assert.Equal(t, wantContacts(), p.Contacts)
		assert.Equal(t, []string{"c9", "c8"}, p.RemoveContacts)
		assert.Equal(t, "sync", p.ChangeType)
	}
}

func TestFanOut_PersistThenEmit_UsesStoreSeqAndReplayDecodesSamePayload(t *testing.T) {
	store := &fakeStore{}
	svc, router := newService(store, &stubDevices{ids: []string{"dev-a", "dev-b"}})

	require.NoError(t, svc.FanOut(context.Background(), update("dev-origin")))

	routes := router.byDevice()
	require.Len(t, routes, 2)

	mappings := usersynccontacts.WireMappings()
	require.Len(t, mappings, 1)
	m := mappings[0]
	require.Equal(t, deviceevent.EventTypeUserSyncContacts, m.EventType)

	for i, e := range store.entries {
		r, ok := routes[e.DeviceID]
		require.Truef(t, ok, "no emit for %s", e.DeviceID)
		assert.Equal(t, "u1", r.userID)
		assert.Equal(t, "user:sync:contacts", r.wire["event"])
		data := r.wire["data"].(map[string]any)
		assert.ElementsMatch(t, []string{"deviceEventSeq", "contacts", "removeContacts", "changeType"}, keys(data))
		assert.Equal(t, float64(100+i), data["deviceEventSeq"], "deviceEventSeq is the store-assigned seq")
		assert.Equal(t, []any{"c9", "c8"}, data["removeContacts"])
		assert.Equal(t, "sync", data["changeType"])

		decoded, err := m.DecodePayload(e.Payload)
		require.NoError(t, err)
		replayed := m.Transformer(deviceevent.DeviceEvent{DeviceSeq: int64(100 + i), Payload: decoded})
		assert.Equal(t, r.wire, toMap(replayed), "replay reproduces the realtime wire")

		var raw map[string]any
		require.NoError(t, json.Unmarshal(e.Payload, &raw))
		assert.NotContains(t, raw, "event", "store payload is not the wire envelope")
		assert.NotContains(t, raw, "deviceEventSeq")
	}
}

func TestFanOut_NilLists_WireIsEmptyArrays(t *testing.T) {
	store := &fakeStore{}
	svc, router := newService(store, &stubDevices{ids: []string{"dev-a"}})

	require.NoError(t, svc.FanOut(context.Background(), messaging.UserContactsUpdatedData{UserID: "u1", DeviceID: "dev-origin"}))

	data := router.byDevice()["dev-a"].wire["data"].(map[string]any)
	assert.Equal(t, []any{}, data["contacts"])
	assert.Equal(t, []any{}, data["removeContacts"])
	assert.Equal(t, "", data["changeType"])
}

func TestFanOut_RemoveOnly_PersistsAndEmitsRemovals(t *testing.T) {
	store := &fakeStore{}
	svc, router := newService(store, &stubDevices{ids: []string{"dev-a"}})

	require.NoError(t, svc.FanOut(context.Background(), messaging.UserContactsUpdatedData{
		UserID:         "u1",
		DeviceID:       "dev-origin",
		RemoveContacts: []string{"c1"},
		ChangeType:     "remove",
	}))

	require.Len(t, store.entries, 1)
	data := router.byDevice()["dev-a"].wire["data"].(map[string]any)
	assert.Equal(t, []any{}, data["contacts"])
	assert.Equal(t, []any{"c1"}, data["removeContacts"])
	assert.Equal(t, "remove", data["changeType"])
}

func TestFanOut_SkipsBlankAndDuplicateDeviceIDs(t *testing.T) {
	store := &fakeStore{}
	svc, router := newService(store, &stubDevices{ids: []string{"", " d1 ", "d1", "d2"}})

	require.NoError(t, svc.FanOut(context.Background(), update("")))

	require.Len(t, store.entries, 2)
	assert.Equal(t, "d1", store.entries[0].DeviceID)
	assert.Equal(t, "d2", store.entries[1].DeviceID)
	assert.Len(t, router.byDevice(), 2)
}

func TestFanOut_NoOtherDevices_SkipsRPC(t *testing.T) {
	for name, ids := range map[string][]string{
		"empty":       {},
		"only blanks": {"", "  "},
	} {
		t.Run(name, func(t *testing.T) {
			store := &fakeStore{}
			svc, router := newService(store, &stubDevices{ids: ids})

			require.NoError(t, svc.FanOut(context.Background(), update("dev-origin")))
			assert.Zero(t, store.calls)
			assert.Empty(t, router.byDevice())
		})
	}
}

func TestFanOut_DeviceLookupError_PropagatesWithoutAppend(t *testing.T) {
	store := &fakeStore{}
	svc, router := newService(store, &stubDevices{err: errors.New("redis down")})

	require.Error(t, svc.FanOut(context.Background(), update("dev-origin")))
	assert.Zero(t, store.calls)
	assert.Empty(t, router.byDevice())
}

func TestFanOut_StoreError_ReturnsErrorAndEmitsNothing(t *testing.T) {
	store := &fakeStore{err: port.ErrGRPCUnavailable}
	svc, router := newService(store, &stubDevices{ids: []string{"d1", "d2"}})

	err := svc.FanOut(context.Background(), update("dev-origin"))
	require.Error(t, err)
	assert.ErrorIs(t, err, port.ErrGRPCUnavailable)
	assert.Equal(t, 1, store.calls)
	assert.Empty(t, router.byDevice())
}

func TestFanOut_ResponseMismatch_ReturnsErrorAndEmitsNothing(t *testing.T) {
	for name, respond := range map[string]func([]deviceeventstore.AppendEntry) []deviceeventstore.AppendedEvent{
		"short response": func(e []deviceeventstore.AppendEntry) []deviceeventstore.AppendedEvent {
			return []deviceeventstore.AppendedEvent{{DeviceID: e[0].DeviceID, DeviceSeq: 1}}
		},
		"device out of order": func(e []deviceeventstore.AppendEntry) []deviceeventstore.AppendedEvent {
			out := make([]deviceeventstore.AppendedEvent, len(e))
			for i := range e {
				out[i] = deviceeventstore.AppendedEvent{DeviceID: e[len(e)-1-i].DeviceID, DeviceSeq: int64(i + 1)}
			}
			return out
		},
	} {
		t.Run(name, func(t *testing.T) {
			store := &fakeStore{respond: respond}
			svc, router := newService(store, &stubDevices{ids: []string{"d1", "d2"}})

			require.Error(t, svc.FanOut(context.Background(), update("dev-origin")))
			assert.Empty(t, router.byDevice())
		})
	}
}
