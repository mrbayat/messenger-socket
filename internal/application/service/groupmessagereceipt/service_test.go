package groupmessagereceipt_test

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"socket-gateway-service/internal/application/port"
	"socket-gateway-service/internal/application/service/eventdispatcher"
	"socket-gateway-service/internal/application/service/groupmessagereceipt"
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
	ids     []string
	err     error
	gotUser string
}

func (s *stubDevices) GetUserDeviceIDs(_ context.Context, userID string) ([]string, error) {
	s.gotUser = userID
	return s.ids, s.err
}
func (s *stubDevices) GetOtherUserDeviceIDs(context.Context, string, string) ([]string, error) {
	return nil, errors.New("must use GetUserDeviceIDs")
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

func newService(store *fakeStore, devs *stubDevices) (*groupmessagereceipt.Service, *fakeRouter) {
	router := &fakeRouter{}
	ed := eventdispatcher.NewService(router)
	return groupmessagereceipt.NewService(store, ed, devs), router
}

func tick(status uint8) messaging.ReceiptStatusData {
	return messaging.ReceiptStatusData{
		GroupID:                "g1",
		MessageID:              "m1",
		SenderUserID:           "sender-1",
		Status:                 status,
		ExpectedRecipientCount: 3,
	}
}

func ts() time.Time {
	return time.Date(2026, 11, 14, 10, 15, 30, 123000000, time.UTC)
}

func TestFanOut_Delivered_OneAppendBatch_EventTypeAndUser(t *testing.T) {
	store := &fakeStore{}
	devs := &stubDevices{ids: []string{"dev-a", "dev-b"}}
	svc, _ := newService(store, devs)

	require.NoError(t, svc.FanOut(context.Background(), tick(messaging.ReceiptStatusDelivered), ts()))

	assert.Equal(t, "sender-1", devs.gotUser)
	require.Equal(t, 1, store.calls)
	require.Len(t, store.entries, 2)
	for i, device := range []string{"dev-a", "dev-b"} {
		e := store.entries[i]
		assert.Equal(t, device, e.DeviceID)
		assert.Equal(t, "sender-1", e.UserID)
		assert.Equal(t, "group:message:delivered", e.EventType)
		assert.Empty(t, e.IdempotencyKey)
	}
}

func TestFanOut_Read_UsesReadEventType(t *testing.T) {
	store := &fakeStore{}
	svc, _ := newService(store, &stubDevices{ids: []string{"dev-a"}})

	require.NoError(t, svc.FanOut(context.Background(), tick(messaging.ReceiptStatusRead), ts()))

	require.Len(t, store.entries, 1)
	assert.Equal(t, "group:message:read", store.entries[0].EventType)
}

func TestFanOut_EveryEntryCarriesTheSamePayload(t *testing.T) {
	store := &fakeStore{}
	svc, _ := newService(store, &stubDevices{ids: []string{"dev-a", "dev-b", "dev-c"}})

	require.NoError(t, svc.FanOut(context.Background(), tick(messaging.ReceiptStatusDelivered), ts()))

	require.Len(t, store.entries, 3)
	for _, e := range store.entries {
		assert.JSONEq(t, string(store.entries[0].Payload), string(e.Payload))
		var p deviceevent.GroupMessageReceiptPayload
		require.NoError(t, json.Unmarshal(e.Payload, &p))
		assert.Equal(t, deviceevent.GroupMessageReceiptPayload{
			GroupID:                "g1",
			MessageID:              "m1",
			Status:                 messaging.ReceiptStatusDelivered,
			ExpectedRecipientCount: 3,
			TimestampMs:            ts().UnixMilli(),
		}, p)
	}
}

func TestFanOut_PersistThenEmit_UsesStoreSeqAndReplayDecodesSamePayload(t *testing.T) {
	store := &fakeStore{}
	svc, router := newService(store, &stubDevices{ids: []string{"dev-a", "dev-b"}})

	require.NoError(t, svc.FanOut(context.Background(), tick(messaging.ReceiptStatusDelivered), ts()))

	routes := router.byDevice()
	require.Len(t, routes, 2)

	mappings := groupmessagereceipt.WireMappings()
	require.Len(t, mappings, 2)
	m := mappings[0]
	require.Equal(t, deviceevent.EventTypeGroupMessageDelivered, m.EventType)

	for i, e := range store.entries {
		r, ok := routes[e.DeviceID]
		require.Truef(t, ok, "no emit for %s", e.DeviceID)
		assert.Equal(t, "sender-1", r.userID)
		assert.Equal(t, "group:message:delivered:sync", r.wire["event"])
		data := r.wire["data"].(map[string]any)
		assert.ElementsMatch(t, []string{
			"deviceEventSeq", "groupId", "messageId", "status", "expectedRecipientCount", "timestamp",
		}, keys(data))
		assert.Equal(t, float64(100+i), data["deviceEventSeq"])
		assert.Equal(t, "g1", data["groupId"])
		assert.Equal(t, "m1", data["messageId"])
		assert.Equal(t, float64(1), data["status"])
		assert.Equal(t, float64(3), data["expectedRecipientCount"])

		decoded, err := m.DecodePayload(e.Payload)
		require.NoError(t, err)
		replayed := m.Transformer(deviceevent.DeviceEvent{
			DeviceSeq: int64(100 + i),
			EventType: deviceevent.EventTypeGroupMessageDelivered,
			Payload:   decoded,
		})
		assert.Equal(t, r.wire, toMap(replayed), "replay reproduces the realtime wire")
	}
}

func TestFanOut_SkipsBlankAndDuplicateDeviceIDs(t *testing.T) {
	store := &fakeStore{}
	svc, router := newService(store, &stubDevices{ids: []string{"", " d1 ", "d1", "d2"}})

	require.NoError(t, svc.FanOut(context.Background(), tick(messaging.ReceiptStatusDelivered), ts()))

	require.Len(t, store.entries, 2)
	assert.Equal(t, "d1", store.entries[0].DeviceID)
	assert.Equal(t, "d2", store.entries[1].DeviceID)
	assert.Len(t, router.byDevice(), 2)
}

func TestFanOut_NoDevices_SkipsRPC(t *testing.T) {
	store := &fakeStore{}
	svc, router := newService(store, &stubDevices{ids: []string{"", "  "}})

	require.NoError(t, svc.FanOut(context.Background(), tick(messaging.ReceiptStatusDelivered), ts()))
	assert.Zero(t, store.calls)
	assert.Empty(t, router.byDevice())
}

func TestFanOut_DeviceLookupError_PropagatesWithoutAppend(t *testing.T) {
	store := &fakeStore{}
	svc, router := newService(store, &stubDevices{err: errors.New("redis down")})

	require.Error(t, svc.FanOut(context.Background(), tick(messaging.ReceiptStatusDelivered), ts()))
	assert.Zero(t, store.calls)
	assert.Empty(t, router.byDevice())
}

func TestFanOut_StoreError_ReturnsErrorAndEmitsNothing(t *testing.T) {
	store := &fakeStore{err: port.ErrGRPCUnavailable}
	svc, router := newService(store, &stubDevices{ids: []string{"d1", "d2"}})

	err := svc.FanOut(context.Background(), tick(messaging.ReceiptStatusDelivered), ts())
	require.Error(t, err)
	assert.ErrorIs(t, err, port.ErrGRPCUnavailable)
	assert.Equal(t, 1, store.calls)
	assert.Empty(t, router.byDevice())
}

func TestFanOut_MissingSender_Errors(t *testing.T) {
	store := &fakeStore{}
	svc, router := newService(store, &stubDevices{ids: []string{"d1"}})
	data := tick(messaging.ReceiptStatusDelivered)
	data.SenderUserID = ""

	require.Error(t, svc.FanOut(context.Background(), data, ts()))
	assert.Zero(t, store.calls)
	assert.Empty(t, router.byDevice())
}

func TestFanOut_UnknownStatus_Errors(t *testing.T) {
	store := &fakeStore{}
	svc, router := newService(store, &stubDevices{ids: []string{"d1"}})

	require.Error(t, svc.FanOut(context.Background(), tick(0), ts()))
	assert.Zero(t, store.calls)
	assert.Empty(t, router.byDevice())
}
