package callincomingpersist_test

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"socket-gateway-service/internal/application/port"
	"socket-gateway-service/internal/application/service/callincomingpersist"
	"socket-gateway-service/internal/application/service/eventdispatcher"
	"socket-gateway-service/internal/domain/call"
	"socket-gateway-service/internal/domain/deviceevent"
	"socket-gateway-service/internal/domain/deviceeventstore"
	"socket-gateway-service/internal/domain/routing"
)

type fakeRouter struct {
	mu      sync.Mutex
	wires   map[string]map[string]any
	routeTo map[string]string
}

func newFakeRouter() *fakeRouter {
	return &fakeRouter{wires: map[string]map[string]any{}, routeTo: map[string]string{}}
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
	f.wires[deviceID] = toMap(payload)
	f.routeTo[deviceID] = userID
	return nil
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

func newService() (*callincomingpersist.Service, *fakeStore, *fakeRouter) {
	store := &fakeStore{}
	router := newFakeRouter()
	return callincomingpersist.NewService(store, eventdispatcher.NewService(router)), store, router
}

func input(envelopes ...call.CallStartEnvelope) callincomingpersist.Input {
	return callincomingpersist.Input{
		CallRoomID:        "room-1",
		CalleeID:          "callee",
		CallerID:          "caller",
		CallerDeviceID:    "caller-dev",
		CallerDisplayName: "Ada",
		CallType:          call.CallTypeVideo,
		Envelopes:         envelopes,
		Timestamp:         1700000000000,
	}
}

func TestPersistAndEmit_OneRowPerReceiverDevice(t *testing.T) {
	svc, store, router := newService()
	ctx := context.Background()

	p, err := svc.Persist(ctx, input(
		call.CallStartEnvelope{ReceiverDeviceID: "dev-a", Ciphertext: "ct-a"},
		call.CallStartEnvelope{ReceiverDeviceID: " dev-b ", Ciphertext: "ct-b"},
	))
	require.NoError(t, err)

	require.Equal(t, 1, store.calls)
	require.Len(t, store.entries, 2)
	for i, want := range []struct{ device, ct string }{{"dev-a", "ct-a"}, {"dev-b", "ct-b"}} {
		e := store.entries[i]
		assert.Equal(t, want.device, e.DeviceID)
		assert.Equal(t, "callee", e.UserID)
		assert.Equal(t, "call:incoming:offline", e.EventType)
		assert.Equal(t, "room-1:"+want.device+":call:incoming:offline", e.IdempotencyKey)

		var payload deviceevent.CallIncomingPayload
		require.NoError(t, json.Unmarshal(e.Payload, &payload))
		assert.Equal(t, deviceevent.CallIncomingPayload{
			CallRoomID:        "room-1",
			CallerID:          "caller",
			CallerDeviceID:    "caller-dev",
			CallerDisplayName: "Ada",
			CallType:          "VIDEO",
			Ciphertext:        want.ct,
			Timestamp:         1700000000000,
		}, payload)
	}

	assert.Empty(t, router.wires, "Persist must not emit")
	svc.Emit(ctx, p)

	require.Len(t, router.wires, 2)
	assert.Equal(t, "callee", router.routeTo["dev-a"])
	assert.Equal(t, "callee", router.routeTo["dev-b"])

	wire := router.wires["dev-b"]
	assert.Equal(t, "call:incoming", wire["event"])
	assert.Equal(t, "success", wire["status"])
	assert.Equal(t, map[string]any{
		"deviceEventSeq":    float64(101),
		"callRoomId":        "room-1",
		"callerId":          "caller",
		"callerDeviceId":    "caller-dev",
		"callerDisplayName": "Ada",
		"callType":          "VIDEO",
		"ciphertext":        "ct-b",
		"timestamp":         float64(1700000000000),
	}, wire["data"])
	assert.Equal(t, float64(100), router.wires["dev-a"]["data"].(map[string]any)["deviceEventSeq"])
}

func TestPersist_SkipsBlankAndDuplicateDevices(t *testing.T) {
	svc, store, _ := newService()

	_, err := svc.Persist(context.Background(), input(
		call.CallStartEnvelope{ReceiverDeviceID: "dev-a", Ciphertext: "first"},
		call.CallStartEnvelope{ReceiverDeviceID: "  ", Ciphertext: "blank"},
		call.CallStartEnvelope{ReceiverDeviceID: "dev-a", Ciphertext: "second"},
	))
	require.NoError(t, err)

	require.Len(t, store.entries, 1)
	var payload deviceevent.CallIncomingPayload
	require.NoError(t, json.Unmarshal(store.entries[0].Payload, &payload))
	assert.Equal(t, "first", payload.Ciphertext)
}

func TestPersist_NoUsableEnvelope_NoRPCAndEmitIsNoop(t *testing.T) {
	svc, store, router := newService()

	p, err := svc.Persist(context.Background(), input())
	require.NoError(t, err)
	assert.Equal(t, 0, store.calls)

	svc.Emit(context.Background(), p)
	assert.Empty(t, router.wires)
}

func TestPersist_AppendError_ReturnsError(t *testing.T) {
	svc, store, _ := newService()
	store.err = errors.New("deadline exceeded")

	_, err := svc.Persist(context.Background(), input(call.CallStartEnvelope{ReceiverDeviceID: "dev-a", Ciphertext: "ct"}))
	require.Error(t, err)
	assert.ErrorIs(t, err, store.err)
}

func TestPersist_MismatchedResponse_ReturnsError(t *testing.T) {
	svc, store, _ := newService()
	store.respond = func([]deviceeventstore.AppendEntry) []deviceeventstore.AppendedEvent {
		return []deviceeventstore.AppendedEvent{{DeviceID: "other", DeviceSeq: 1}}
	}

	_, err := svc.Persist(context.Background(), input(call.CallStartEnvelope{ReceiverDeviceID: "dev-a", Ciphertext: "ct"}))
	require.Error(t, err)
}

func TestWireMappings_ReplayAsOfflineEvent(t *testing.T) {
	mappings := callincomingpersist.WireMappings()
	require.Len(t, mappings, 2)
	assert.Equal(t, deviceevent.EventTypeCallIncomingOffline, mappings[0].EventType)
	assert.Equal(t, deviceevent.EventTypeCallIncoming, mappings[1].EventType, "legacy rows stored before the offline name")

	raw, err := json.Marshal(deviceevent.CallIncomingPayload{
		CallRoomID:        "room-1",
		CallerID:          "caller",
		CallerDeviceID:    "caller-dev",
		CallerDisplayName: "Ada",
		CallType:          "VOICE",
		Ciphertext:        "ct",
		Timestamp:         1700000000000,
	})
	require.NoError(t, err)

	for _, m := range mappings {
		t.Run(string(m.EventType), func(t *testing.T) {
			decoded, err := m.DecodePayload(raw)
			require.NoError(t, err)

			wire := toMap(m.Transformer(deviceevent.DeviceEvent{DeviceSeq: 7, EventType: m.EventType, Payload: decoded}))
			assert.Equal(t, "call:incoming:offline", wire["event"])
			assert.Equal(t, map[string]any{
				"deviceEventSeq":    float64(7),
				"callRoomId":        "room-1",
				"callerId":          "caller",
				"callerDeviceId":    "caller-dev",
				"callerDisplayName": "Ada",
				"callType":          "VOICE",
				"ciphertext":        "ct",
				"timestamp":         float64(1700000000000),
			}, wire["data"])

			_, err = m.DecodePayload([]byte("not-json"))
			require.Error(t, err)
			assert.Nil(t, m.Transformer(deviceevent.DeviceEvent{Payload: 123}))
		})
	}
}

func TestTransformer_RowWithoutTimestamp_FallsBackToCreatedAt(t *testing.T) {
	m := callincomingpersist.WireMappings()[0]
	decoded, err := m.DecodePayload([]byte(`{"callRoomId":"room-1","ciphertext":"ct"}`))
	require.NoError(t, err)

	wire := toMap(m.Transformer(deviceevent.DeviceEvent{DeviceSeq: 3, Payload: decoded, CreatedAt: 1690000000000}))
	assert.Equal(t, float64(1690000000000), wire["data"].(map[string]any)["timestamp"])
}
