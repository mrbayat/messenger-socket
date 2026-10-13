package directmessagedeletechatpersist_test

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"socket-gateway-service/internal/application/port"
	"socket-gateway-service/internal/application/service/directmessagedeletechatpersist"
	"socket-gateway-service/internal/application/service/directmessagedeletechatsync"
	"socket-gateway-service/internal/application/service/eventdispatcher"
	"socket-gateway-service/internal/domain/chat/directmessage"
	"socket-gateway-service/internal/domain/deviceevent"
	"socket-gateway-service/internal/domain/deviceeventstore"
	"socket-gateway-service/internal/domain/routing"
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

func newService(store *fakeStore) (*directmessagedeletechatpersist.Service, *fakeRouter) {
	router := &fakeRouter{}
	ed := eventdispatcher.NewService(router)
	return directmessagedeletechatpersist.NewService(store,
		directmessagedeletechatsync.NewService(ed),
	), router
}

const (
	userID    = "user-1"
	originDev = "dev-origin"
	chatID    = "chat-0123456789abcdef"
)

func input(deviceIDs ...string) directmessage.DeleteChatSyncDispatchInput {
	return directmessage.DeleteChatSyncDispatchInput{
		UserID:              userID,
		OriginatingDeviceID: originDev,
		ChatID:              chatID,
		DeviceIDs:           deviceIDs,
	}
}

func fullInput() directmessage.DeleteChatSyncDispatchInput {
	return input("dev-1", originDev, "dev-2", "")
}

func TestPersist_OneAppendBatch_EmptyKeysAndSessionUser(t *testing.T) {
	store := &fakeStore{}
	svc, _ := newService(store)

	_, err := svc.Persist(context.Background(), fullInput())
	require.NoError(t, err)

	require.Equal(t, 1, store.calls)
	require.Len(t, store.entries, 2, "originating and blank excluded")
	for i, device := range []string{"dev-1", "dev-2"} {
		e := store.entries[i]
		assert.Equal(t, device, e.DeviceID)
		assert.Equal(t, userID, e.UserID)
		assert.Equal(t, "DIRECT_MESSAGE_CHAT_DELETED", e.EventType)
		assert.Empty(t, e.IdempotencyKey, "delete-chat never sends an idempotency key")
	}
}

func TestPersist_PayloadIsChatIDOnly(t *testing.T) {
	store := &fakeStore{}
	svc, _ := newService(store)

	_, err := svc.Persist(context.Background(), input("dev-1"))
	require.NoError(t, err)
	require.Len(t, store.entries, 1)

	var raw map[string]any
	require.NoError(t, json.Unmarshal(store.entries[0].Payload, &raw))
	assert.Equal(t, map[string]any{"chatId": chatID}, raw)
}

func TestPersist_RepeatedRequest_AppendsFreshRows(t *testing.T) {
	store := &fakeStore{}
	svc, _ := newService(store)

	_, err := svc.Persist(context.Background(), fullInput())
	require.NoError(t, err)
	first := store.entries
	_, err = svc.Persist(context.Background(), fullInput())
	require.NoError(t, err)

	assert.Equal(t, 2, store.calls)
	assert.Equal(t, first, store.entries, "same request → same rows, no key to dedupe them")
}

func TestPersistThenEmit_UsesStoreSeqAndReplayDecodesSamePayload(t *testing.T) {
	store := &fakeStore{}
	svc, router := newService(store)

	p, err := svc.Persist(context.Background(), fullInput())
	require.NoError(t, err)
	assert.Empty(t, router.byDevice(), "nothing emitted before Emit")

	svc.Emit(context.Background(), p)

	routes := router.byDevice()
	require.Len(t, routes, 2)
	assert.NotContains(t, routes, originDev)

	mappings := directmessagedeletechatsync.WireMappings()
	require.Len(t, mappings, 1)
	m := mappings[0]
	require.Equal(t, deviceevent.EventTypeDirectMessageChatDeleted, m.EventType)

	for i, e := range store.entries {
		r, ok := routes[e.DeviceID]
		require.Truef(t, ok, "no emit for %s", e.DeviceID)
		assert.Equal(t, userID, r.userID)
		assert.Equal(t, "DIRECT_MESSAGE_CHAT_DELETED", r.wire["event"])
		data := r.wire["data"].(map[string]any)
		assert.Equal(t, map[string]any{"deviceEventSeq": float64(100 + i), "chatId": chatID}, data, "deviceEventSeq is the store-assigned seq; chatId is the only other field")

		// The stored payload is the INTERNAL struct JSON: decoding it the
		// way replay does must reproduce the realtime wire exactly.
		decoded, err := m.DecodePayload(e.Payload)
		require.NoError(t, err)
		replayed := m.Transformer(deviceevent.DeviceEvent{DeviceSeq: int64(100 + i), Payload: decoded})
		assert.Equal(t, r.wire, toMap(replayed))

		var raw map[string]any
		require.NoError(t, json.Unmarshal(e.Payload, &raw))
		assert.NotContains(t, raw, "event", "store payload is not the wire envelope")
		assert.NotContains(t, raw, "deviceEventSeq")
	}
}

func TestPersist_DuplicateDevice_PersistedOnce(t *testing.T) {
	store := &fakeStore{}
	svc, _ := newService(store)

	_, err := svc.Persist(context.Background(), input("dev-1", "dev-1"))
	require.NoError(t, err)
	require.Len(t, store.entries, 1)
	var payload deviceevent.DirectMessageChatDeletedPayload
	require.NoError(t, json.Unmarshal(store.entries[0].Payload, &payload))
	assert.Equal(t, chatID, payload.ChatID)
}

func TestPersist_NoValidTargets_SkipsRPC(t *testing.T) {
	for name, in := range map[string]directmessage.DeleteChatSyncDispatchInput{
		"no devices":              input(),
		"only originating device": input(originDev),
		"blank entries":           input("", ""),
		"no user": func() directmessage.DeleteChatSyncDispatchInput {
			in := input("dev-1")
			in.UserID = ""
			return in
		}(),
		"no chat": func() directmessage.DeleteChatSyncDispatchInput {
			in := input("dev-1")
			in.ChatID = ""
			return in
		}(),
	} {
		t.Run(name, func(t *testing.T) {
			store := &fakeStore{}
			svc, router := newService(store)

			p, err := svc.Persist(context.Background(), in)
			require.NoError(t, err)
			assert.Zero(t, store.calls)

			svc.Emit(context.Background(), p)
			assert.Empty(t, router.byDevice())
		})
	}
}

func TestPersist_RPCError_ReturnsErrorAndEmitsNothing(t *testing.T) {
	store := &fakeStore{err: port.ErrGRPCUnavailable}
	svc, router := newService(store)

	p, err := svc.Persist(context.Background(), fullInput())
	require.Error(t, err)
	assert.ErrorIs(t, err, port.ErrGRPCUnavailable)

	svc.Emit(context.Background(), p)
	assert.Empty(t, router.byDevice())
}

func TestPersist_ResponseMismatch_ReturnsError(t *testing.T) {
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
			svc, router := newService(store)

			p, err := svc.Persist(context.Background(), fullInput())
			require.Error(t, err)

			svc.Emit(context.Background(), p)
			assert.Empty(t, router.byDevice())
		})
	}
}
