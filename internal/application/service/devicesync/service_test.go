package devicesync_test

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"socket-gateway-service/internal/application/port"
	"socket-gateway-service/internal/application/response"
	"socket-gateway-service/internal/application/routing/dispatcher"
	"socket-gateway-service/internal/application/service/devicereplay"
	"socket-gateway-service/internal/application/service/devicesync"
	"socket-gateway-service/internal/application/service/wiretransformerregistry"
	"socket-gateway-service/internal/domain/deviceevent"
	"socket-gateway-service/internal/domain/deviceeventstore"
	"socket-gateway-service/internal/domain/event"
	"socket-gateway-service/internal/domain/routing"
)

const (
	testSocketID  = "sock-1"
	testDeviceID  = "dev-1"
	testEventType = deviceevent.EventType("TEST_EVENT")
)

type loadCall struct {
	deviceID string
	afterSeq int64
}

type fakeStore struct {
	mu     sync.Mutex
	calls  []loadCall
	result port.LoadBatchResult
	err    error
}

func (f *fakeStore) LoadBatch(_ context.Context, deviceID string, afterSeq int64) (port.LoadBatchResult, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, loadCall{deviceID, afterSeq})
	return f.result, f.err
}

func (f *fakeStore) AppendBatch(context.Context, []deviceeventstore.AppendEntry) ([]deviceeventstore.AppendedEvent, error) {
	panic("AppendBatch must not be called by devicesync")
}

type localEmit struct {
	socketID string
	payload  any
}

type fakeDispatcher struct {
	mu    sync.Mutex
	emits []localEmit
}

func (d *fakeDispatcher) EmitLocal(_ context.Context, socketID string, payload any) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.emits = append(d.emits, localEmit{socketID, payload})
	return nil
}

func (d *fakeDispatcher) RouteToUser(context.Context, string, any) error    { panic("unexpected") }
func (d *fakeDispatcher) RouteToUsers(context.Context, []string, any) error { panic("unexpected") }
func (d *fakeDispatcher) RouteToDevice(context.Context, string, string, any) error {
	panic("unexpected")
}
func (d *fakeDispatcher) Route(context.Context, routing.OutboundMessage) (routing.DeliveryOutcome, error) {
	panic("unexpected")
}

var _ dispatcher.Dispatcher = (*fakeDispatcher)(nil)

func newService(t *testing.T, store *fakeStore) (*devicesync.Service, *fakeDispatcher) {
	t.Helper()
	registry := wiretransformerregistry.New()
	require.NoError(t, registry.Register(wiretransformerregistry.Mapping{
		EventType:     testEventType,
		DecodePayload: func(b []byte) (any, error) { return string(b), nil },
		Transformer: func(env deviceevent.DeviceEvent) any {
			return map[string]any{"seq": env.DeviceSeq, "payload": env.Payload}
		},
	}))
	disp := &fakeDispatcher{}
	return devicesync.NewService(devicereplay.NewService(store, registry), disp), disp
}

func storedRow(seq int64) deviceeventstore.Entity {
	return deviceeventstore.Entity{
		DeviceID:  testDeviceID,
		DeviceSeq: seq,
		EventType: string(testEventType),
		Payload:   []byte("p"),
		CreatedAt: time.UnixMilli(1_700_000_000_000),
	}
}

func TestOnIdentify_EmptyPage_EmitsNothing(t *testing.T) {
	store := &fakeStore{result: port.LoadBatchResult{NextSeq: 7}}
	svc, disp := newService(t, store)

	require.NoError(t, svc.OnIdentify(context.Background(), testSocketID, testDeviceID, 7))

	assert.Equal(t, []loadCall{{testDeviceID, 7}}, store.calls, "one LoadBatch after lastDeviceEventSeq")
	assert.Empty(t, disp.emits, "up-to-date device gets no DEVICE_EVENT_BATCH at IDENTIFY")
}

func TestOnIdentify_PageWithEvents_EmitsOneBatch(t *testing.T) {
	store := &fakeStore{result: port.LoadBatchResult{
		Events:  []deviceeventstore.Entity{storedRow(8), storedRow(9)},
		NextSeq: 9,
		HasMore: true,
	}}
	svc, disp := newService(t, store)

	require.NoError(t, svc.OnIdentify(context.Background(), testSocketID, testDeviceID, 7))

	assert.Equal(t, []loadCall{{testDeviceID, 7}}, store.calls, "exactly one LoadBatch")
	require.Len(t, disp.emits, 1)
	assert.Equal(t, testSocketID, disp.emits[0].socketID)
	want := response.Success(event.DeviceEventBatch, devicesync.DeviceEventBatchData{
		Events: []any{
			map[string]any{"seq": int64(8), "payload": "p"},
			map[string]any{"seq": int64(9), "payload": "p"},
		},
		NextSeq: 9,
		HasMore: true,
	})
	assert.Equal(t, want, disp.emits[0].payload)
}

func TestOnIdentify_AllRowsSkipped_EmitsEmptyBatchToKeepPaging(t *testing.T) {
	bad := storedRow(8)
	bad.EventType = "NOT_REGISTERED"
	worse := storedRow(9)
	worse.EventType = "NOT_REGISTERED"
	store := &fakeStore{result: port.LoadBatchResult{
		Events:  []deviceeventstore.Entity{bad, worse},
		NextSeq: 9,
		HasMore: true,
	}}
	svc, disp := newService(t, store)

	require.NoError(t, svc.OnIdentify(context.Background(), testSocketID, testDeviceID, 7))

	require.Len(t, disp.emits, 1, "a page of only skipped rows is still a replay")
	want := response.Success(event.DeviceEventBatch, devicesync.DeviceEventBatchData{
		Events:  []any{},
		NextSeq: 9,
		HasMore: true,
	})
	assert.Equal(t, want, disp.emits[0].payload)
}

func TestOnIdentify_AllRowsSkippedLastPage_EmitsEmptyBatch(t *testing.T) {
	bad := storedRow(8)
	bad.EventType = "NOT_REGISTERED"
	store := &fakeStore{result: port.LoadBatchResult{
		Events:  []deviceeventstore.Entity{bad},
		NextSeq: 8,
	}}
	svc, disp := newService(t, store)

	require.NoError(t, svc.OnIdentify(context.Background(), testSocketID, testDeviceID, 7))

	require.Len(t, disp.emits, 1, "client must still learn the advanced cursor")
	want := response.Success(event.DeviceEventBatch, devicesync.DeviceEventBatchData{
		Events:  []any{},
		NextSeq: 8,
		HasMore: false,
	})
	assert.Equal(t, want, disp.emits[0].payload)
}

func TestOnIdentify_BadRowAmongValid_EmitsValidOnly(t *testing.T) {
	bad := storedRow(9)
	bad.EventType = "NOT_REGISTERED"
	store := &fakeStore{result: port.LoadBatchResult{
		Events:  []deviceeventstore.Entity{storedRow(8), bad, storedRow(10)},
		NextSeq: 10,
		HasMore: true,
	}}
	svc, disp := newService(t, store)

	require.NoError(t, svc.OnIdentify(context.Background(), testSocketID, testDeviceID, 7))

	require.Len(t, disp.emits, 1)
	want := response.Success(event.DeviceEventBatch, devicesync.DeviceEventBatchData{
		Events: []any{
			map[string]any{"seq": int64(8), "payload": "p"},
			map[string]any{"seq": int64(10), "payload": "p"},
		},
		NextSeq: 10,
		HasMore: true,
	})
	assert.Equal(t, want, disp.emits[0].payload)
}

func TestOnIdentify_StoreError_EmitsInternalServerError(t *testing.T) {
	store := &fakeStore{err: errors.New("store down")}
	svc, disp := newService(t, store)

	require.NoError(t, svc.OnIdentify(context.Background(), testSocketID, testDeviceID, 3))

	require.Len(t, disp.emits, 1, "no DEVICE_EVENT_BATCH on store failure")
	assert.Equal(t, response.SuccessEmpty(event.InternalServerError), disp.emits[0].payload)
}

func TestEmitNextBatch_EmptyPage_StillEmits(t *testing.T) {
	store := &fakeStore{result: port.LoadBatchResult{}}
	svc, disp := newService(t, store)

	svc.EmitNextBatch(context.Background(), testSocketID, testDeviceID, 12)

	assert.Equal(t, []loadCall{{testDeviceID, 12}}, store.calls)
	require.Len(t, disp.emits, 1, "DEVICE_SYNC_NEXT always answers, even with an empty page")
	want := response.Success(event.DeviceEventBatch, devicesync.DeviceEventBatchData{
		Events:  []any{},
		NextSeq: 12,
		HasMore: false,
	})
	assert.Equal(t, want, disp.emits[0].payload)
}
