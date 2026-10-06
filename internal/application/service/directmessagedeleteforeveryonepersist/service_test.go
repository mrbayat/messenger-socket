package directmessagedeleteforeveryonepersist_test

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"socket-gateway-service/internal/application/port"
	"socket-gateway-service/internal/application/service/directmessagedeleteforeveryonepersist"
	"socket-gateway-service/internal/application/service/directmessagedeleteforeveryonesync"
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

// byKey indexes routes by "userID|deviceID".
func (f *fakeRouter) byKey() map[string]route {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make(map[string]route, len(f.routes))
	for _, r := range f.routes {
		out[r.userID+"|"+r.deviceID] = r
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

func newService(store *fakeStore) (*directmessagedeleteforeveryonepersist.Service, *fakeRouter) {
	router := &fakeRouter{}
	ed := eventdispatcher.NewService(router)
	return directmessagedeleteforeveryonepersist.NewService(store,
		directmessagedeleteforeveryonesync.NewService(ed),
	), router
}

const (
	senderUser = "sender-user"
	recvUser   = "recv-user"
	originDev  = "sender-dev-origin"
	chatID     = "chat-1"
)

func input(messages ...directmessage.DirectMessageDeleteForEveryoneMessage) directmessage.DeleteForEveryoneSyncDispatchInput {
	return directmessage.DeleteForEveryoneSyncDispatchInput{
		SenderUserID:        senderUser,
		OriginatingDeviceID: originDev,
		ReceiverID:          recvUser,
		ChatID:              chatID,
		Messages:            messages,
	}
}

func recv(deviceID, ct string) directmessage.DirectMessageDeleteForEveryoneMessage {
	return directmessage.DirectMessageDeleteForEveryoneMessage{DeviceID: deviceID, Ciphertext: ct}
}

func comp(deviceID, ct string) directmessage.DirectMessageDeleteForEveryoneMessage {
	return directmessage.DirectMessageDeleteForEveryoneMessage{DeviceID: deviceID, IsSenderCompanion: true, Ciphertext: ct}
}

func fullInput() directmessage.DeleteForEveryoneSyncDispatchInput {
	return input(
		recv("recv-1", "ct-r1"),
		comp("comp-1", "ct-c1"),
		recv("recv-2", "ct-r2"),
		comp(originDev, "ct-origin"),
		recv("", "ct-blank"),
	)
}

func TestPersist_OneAppendBatch_EmptyKeysAndPerSideUser(t *testing.T) {
	store := &fakeStore{}
	svc, _ := newService(store)

	_, err := svc.Persist(context.Background(), fullInput())
	require.NoError(t, err)

	require.Equal(t, 1, store.calls)
	require.Len(t, store.entries, 3, "originating companion and blank excluded")

	want := []struct{ device, user string }{
		{"recv-1", recvUser},
		{"comp-1", senderUser},
		{"recv-2", recvUser},
	}
	for i, w := range want {
		e := store.entries[i]
		assert.Equal(t, w.device, e.DeviceID)
		assert.Equal(t, w.user, e.UserID)
		assert.Equal(t, "DIRECT_MESSAGE_DELETED_FOR_EVERYONE", e.EventType, "one event type for both sides")
		assert.Empty(t, e.IdempotencyKey, "delete-for-everyone never sends an idempotency key")
	}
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
	assert.Empty(t, router.byKey(), "nothing emitted before Emit")

	svc.Emit(context.Background(), p)

	routes := router.byKey()
	require.Len(t, routes, 3)
	assert.NotContains(t, routes, senderUser+"|"+originDev)

	mappings := directmessagedeleteforeveryonesync.WireMappings()
	require.Len(t, mappings, 1)
	m := mappings[0]
	require.Equal(t, deviceevent.EventTypeDirectMessageDeletedForEveryone, m.EventType)

	for i, e := range store.entries {
		r, ok := routes[e.UserID+"|"+e.DeviceID]
		require.Truef(t, ok, "no emit for %s %s", e.UserID, e.DeviceID)
		assert.Equal(t, "DIRECT_MESSAGE_DELETED_FOR_EVERYONE", r.wire["event"])
		data := r.wire["data"].(map[string]any)
		assert.Equal(t, float64(100+i), data["deviceEventSeq"], "deviceEventSeq is the store-assigned seq")
		assert.Equal(t, chatID, data["chatId"])
		assert.Equal(t, senderUser, data["senderId"])
		assert.Equal(t, originDev, data["senderDeviceId"])
		assert.NotContains(t, data, "isSenderCompanion")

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

	assert.Equal(t, "ct-r1", routes[recvUser+"|recv-1"].wire["data"].(map[string]any)["ciphertext"])
	assert.Equal(t, "ct-c1", routes[senderUser+"|comp-1"].wire["data"].(map[string]any)["ciphertext"])
}

func TestPersist_ReceiverWithOriginatingDeviceID_IsKept(t *testing.T) {
	store := &fakeStore{}
	svc, router := newService(store)

	p, err := svc.Persist(context.Background(), input(
		recv(originDev, "ct-recv"),
		comp(originDev, "ct-origin"),
	))
	require.NoError(t, err)

	require.Len(t, store.entries, 1, "only the originating COMPANION is excluded")
	assert.Equal(t, originDev, store.entries[0].DeviceID)
	assert.Equal(t, recvUser, store.entries[0].UserID)

	svc.Emit(context.Background(), p)
	routes := router.byKey()
	require.Len(t, routes, 1)
	assert.Equal(t, "ct-recv", routes[recvUser+"|"+originDev].wire["data"].(map[string]any)["ciphertext"])
}

func TestPersist_SameDeviceIDForReceiverAndCompanion_BothPersistedAndEmitted(t *testing.T) {
	store := &fakeStore{}
	svc, router := newService(store)

	p, err := svc.Persist(context.Background(), input(
		recv("shared", "ct-recv"),
		comp("shared", "ct-comp"),
	))
	require.NoError(t, err)
	require.Len(t, store.entries, 2)
	assert.Equal(t, recvUser, store.entries[0].UserID)
	assert.Equal(t, senderUser, store.entries[1].UserID)

	svc.Emit(context.Background(), p)
	routes := router.byKey()
	require.Len(t, routes, 2)
	r := routes[recvUser+"|shared"].wire["data"].(map[string]any)
	c := routes[senderUser+"|shared"].wire["data"].(map[string]any)
	assert.Equal(t, "ct-recv", r["ciphertext"])
	assert.Equal(t, float64(100), r["deviceEventSeq"])
	assert.Equal(t, "ct-comp", c["ciphertext"])
	assert.Equal(t, float64(101), c["deviceEventSeq"])
}

func TestPersist_DuplicateDevice_PersistedOnce(t *testing.T) {
	store := &fakeStore{}
	svc, _ := newService(store)

	_, err := svc.Persist(context.Background(), input(
		recv("recv-1", "first"),
		recv("recv-1", "second"),
		comp("comp-1", "first"),
		comp("comp-1", "second"),
	))
	require.NoError(t, err)
	require.Len(t, store.entries, 2)
	for _, e := range store.entries {
		var payload deviceevent.DirectMessageDeletedForEveryonePayload
		require.NoError(t, json.Unmarshal(e.Payload, &payload))
		assert.Equal(t, "first", payload.Ciphertext)
	}
}

func TestPersist_NoValidTargets_SkipsRPC(t *testing.T) {
	for name, in := range map[string]directmessage.DeleteForEveryoneSyncDispatchInput{
		"only originating companion": input(comp(originDev, "ct")),
		"blank entries":              input(recv("recv-1", ""), comp("", "ct")),
		"receiver without receiverId": func() directmessage.DeleteForEveryoneSyncDispatchInput {
			in := input(recv("recv-1", "ct"))
			in.ReceiverID = ""
			return in
		}(),
		"companion without sender": func() directmessage.DeleteForEveryoneSyncDispatchInput {
			in := input(comp("comp-1", "ct"))
			in.SenderUserID = ""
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
			assert.Empty(t, router.byKey())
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
	assert.Empty(t, router.byKey())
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
			assert.Empty(t, router.byKey())
		})
	}
}
