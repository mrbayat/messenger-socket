package sessionlogout_test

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
	"socket-gateway-service/internal/application/service/sessionlogout"
	"socket-gateway-service/internal/domain/deviceevent"
	"socket-gateway-service/internal/domain/deviceeventstore"
	"socket-gateway-service/internal/domain/routing"
)

// recorder is the single ordered log shared by every fake, so tests can
// assert the cross-dependency order (append → emits → nudge).
type recorder struct {
	mu      sync.Mutex
	entries []string
	wires   map[string]map[string]any
	routeTo map[string]string
}

func newRecorder() *recorder {
	return &recorder{wires: map[string]map[string]any{}, routeTo: map[string]string{}}
}

func (r *recorder) add(entry string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.entries = append(r.entries, entry)
}

func (r *recorder) log() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string(nil), r.entries...)
}

type fakeRouter struct{ rec *recorder }

func (f *fakeRouter) EmitLocal(context.Context, string, any) error      { return nil }
func (f *fakeRouter) RouteToUser(context.Context, string, any) error    { return nil }
func (f *fakeRouter) RouteToUsers(context.Context, []string, any) error { return nil }
func (f *fakeRouter) Route(context.Context, routing.OutboundMessage) (routing.DeliveryOutcome, error) {
	return routing.DeliveryOutcome{}, nil
}
func (f *fakeRouter) RouteToDevice(_ context.Context, userID, deviceID string, payload any) error {
	f.rec.mu.Lock()
	f.rec.wires[deviceID] = toMap(payload)
	f.rec.routeTo[deviceID] = userID
	f.rec.mu.Unlock()
	f.rec.add("emit:" + deviceID)
	return nil
}

type fakeStore struct {
	rec     *recorder
	calls   int
	entries []deviceeventstore.AppendEntry
	err     error
	respond func([]deviceeventstore.AppendEntry) []deviceeventstore.AppendedEvent
}

func (s *fakeStore) LoadBatch(context.Context, string, int64) (port.LoadBatchResult, error) {
	return port.LoadBatchResult{}, errors.New("not used")
}

func (s *fakeStore) AppendBatch(_ context.Context, entries []deviceeventstore.AppendEntry) ([]deviceeventstore.AppendedEvent, error) {
	s.rec.add("append")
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
	rec   *recorder
	calls []string
}

func (s *stubDevices) FanOut(_ context.Context, userID string) {
	s.calls = append(s.calls, userID)
	s.rec.add("nudge")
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

type fixture struct {
	svc     *sessionlogout.Service
	rec     *recorder
	store   *fakeStore
	devices *stubDevices
}

func newFixture(configure func(*fakeStore)) fixture {
	rec := newRecorder()
	store := &fakeStore{rec: rec}
	if configure != nil {
		configure(store)
	}
	devices := &stubDevices{rec: rec}
	ed := eventdispatcher.NewService(&fakeRouter{rec: rec})
	return fixture{
		svc:     sessionlogout.NewService(store, ed, devices),
		rec:     rec,
		store:   store,
		devices: devices,
	}
}

func TestFanOut_OneAppendBatch_EventTypeEmptyKeysEmptyPayload(t *testing.T) {
	f := newFixture(nil)

	require.NoError(t, f.svc.FanOut(context.Background(), "owner", []string{"d1", "d2"}))

	require.Equal(t, 1, f.store.calls)
	require.Len(t, f.store.entries, 2)
	for i, device := range []string{"d1", "d2"} {
		e := f.store.entries[i]
		assert.Equal(t, device, e.DeviceID)
		assert.Equal(t, "owner", e.UserID)
		assert.Equal(t, "SESSION_LOGOUT", e.EventType)
		assert.Empty(t, e.IdempotencyKey, "logout never sends an idempotency key")
		assert.JSONEq(t, `{}`, string(e.Payload))
	}
}

func TestFanOut_PersistThenEmitThenNudge(t *testing.T) {
	f := newFixture(nil)

	require.NoError(t, f.svc.FanOut(context.Background(), "owner", []string{"d1", "d2"}))

	log := f.rec.log()
	require.Len(t, log, 4)
	assert.Equal(t, "append", log[0])
	assert.ElementsMatch(t, []string{"emit:d1", "emit:d2"}, log[1:3])
	assert.Equal(t, "nudge", log[3], "user:update:devices only after persist + emit")
	assert.Equal(t, []string{"owner"}, f.devices.calls)
}

func TestFanOut_WireIsDeviceEventSeqOnly_AndReplayMatches(t *testing.T) {
	f := newFixture(nil)

	require.NoError(t, f.svc.FanOut(context.Background(), "owner", []string{"d1", "d2"}))

	mappings := sessionlogout.WireMappings()
	require.Len(t, mappings, 1)
	m := mappings[0]
	require.Equal(t, deviceevent.EventTypeSessionLogout, m.EventType)

	for i, e := range f.store.entries {
		wire, ok := f.rec.wires[e.DeviceID]
		require.Truef(t, ok, "no emit for %s", e.DeviceID)
		assert.Equal(t, "owner", f.rec.routeTo[e.DeviceID])
		assert.Equal(t, "SESSION_LOGOUT", wire["event"])
		assert.Equal(t, map[string]any{"deviceEventSeq": float64(100 + i)}, wire["data"],
			"wire data is exactly {deviceEventSeq} with the store-assigned seq")

		decoded, err := m.DecodePayload(e.Payload)
		require.NoError(t, err)
		replayed := m.Transformer(deviceevent.DeviceEvent{DeviceSeq: int64(100 + i), Payload: decoded})
		assert.Equal(t, wire, toMap(replayed), "replay reproduces the realtime wire")
	}
}

func TestFanOut_SkipsBlankAndDuplicateDeviceIDs(t *testing.T) {
	f := newFixture(nil)

	require.NoError(t, f.svc.FanOut(context.Background(), "owner", []string{"", " d1 ", "d1", "d2"}))

	require.Len(t, f.store.entries, 2)
	assert.Equal(t, "d1", f.store.entries[0].DeviceID)
	assert.Equal(t, "d2", f.store.entries[1].DeviceID)
	assert.Equal(t, []string{"owner"}, f.devices.calls)
}

func TestFanOut_NoUsableDevices_SkipsRPCButStillNudges(t *testing.T) {
	f := newFixture(nil)

	require.NoError(t, f.svc.FanOut(context.Background(), "owner", []string{"", "  "}))

	assert.Zero(t, f.store.calls)
	assert.Equal(t, []string{"nudge"}, f.rec.log())
	assert.Equal(t, []string{"owner"}, f.devices.calls)
}

func TestFanOut_StoreError_NoEmitNoNudge(t *testing.T) {
	f := newFixture(func(s *fakeStore) { s.err = port.ErrGRPCUnavailable })

	err := f.svc.FanOut(context.Background(), "owner", []string{"d1", "d2"})
	require.Error(t, err)
	assert.ErrorIs(t, err, port.ErrGRPCUnavailable)

	assert.Equal(t, []string{"append"}, f.rec.log())
	assert.Empty(t, f.devices.calls, "nudge waits for the retry")
}

func TestFanOut_ResponseMismatch_NoEmitNoNudge(t *testing.T) {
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
			f := newFixture(func(s *fakeStore) { s.respond = respond })

			require.Error(t, f.svc.FanOut(context.Background(), "owner", []string{"d1", "d2"}))
			assert.Equal(t, []string{"append"}, f.rec.log())
			assert.Empty(t, f.devices.calls)
		})
	}
}
