package directmessagesendpersist_test

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"socket-gateway-service/internal/application/port"
	"socket-gateway-service/internal/application/service/directmessagedelivery"
	"socket-gateway-service/internal/application/service/directmessagesendersync"
	"socket-gateway-service/internal/application/service/directmessagesendpersist"
	"socket-gateway-service/internal/application/service/eventdispatcher"
	"socket-gateway-service/internal/domain/chat"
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

// byKey indexes routes by "deviceID|event".
func (f *fakeRouter) byKey() map[string]route {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make(map[string]route, len(f.routes))
	for _, r := range f.routes {
		out[r.deviceID+"|"+r.wire["event"].(string)] = r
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

func newService(store *fakeStore) (*directmessagesendpersist.Service, *fakeRouter) {
	router := &fakeRouter{}
	ed := eventdispatcher.NewService(router)
	return directmessagesendpersist.NewService(store,
		directmessagedelivery.NewService(ed),
		directmessagesendersync.NewService(ed),
	), router
}

const (
	clientMsgID = "client-msg-1"
	serverMsgID = "server-msg-1"
	senderUser  = "sender-user"
	recvUser    = "recv-user"
	originDev   = "sender-dev-origin"
)

func input(blocked bool, envelopes []directmessage.MessageEnvelope) directmessagesendpersist.Input {
	return directmessagesendpersist.Input{
		ClientMessageID: clientMsgID,
		Delivery: directmessage.DeliveryDispatchInput{
			MessageID: serverMsgID, MessageType: chat.MessageTypeText, ChatID: "chat-1", Timestamp: 1234,
			ReceiverUserID: recvUser, SenderUserID: senderUser, DisplayName: "Ada", SenderDeviceID: originDev,
			Envelopes: envelopes,
		},
		SenderSync: directmessage.SenderDeviceSyncInput{
			MessageID: serverMsgID, MessageType: chat.MessageTypeText, ChatID: "chat-1", Timestamp: 1234,
			ReceiverUserID: recvUser, SenderUserID: senderUser, OriginatingDeviceID: originDev,
			CanSeen: !blocked, Envelopes: envelopes,
		},
		ReceiverBlocked: blocked,
	}
}

func fullEnvelopes() []directmessage.MessageEnvelope {
	return []directmessage.MessageEnvelope{
		{DeviceID: "recv-1", Ciphertext: "ct-r1"},
		{IsSenderCompanion: true, DeviceID: "comp-1", Ciphertext: "ct-c1"},
		{DeviceID: "recv-2", Ciphertext: "ct-r2"},
		{IsSenderCompanion: true, DeviceID: originDev, Ciphertext: "ct-origin"},
		{DeviceID: "", Ciphertext: "ct-blank"},
	}
}

func TestPersist_OneAppendBatchForReceiversAndCompanions(t *testing.T) {
	store := &fakeStore{}
	svc, _ := newService(store)

	_, err := svc.Persist(context.Background(), input(false, fullEnvelopes()))
	require.NoError(t, err)

	require.Equal(t, 1, store.calls)
	require.Len(t, store.entries, 3, "receivers + companion; originating and blank excluded")

	want := []struct {
		device, user string
		eventType    deviceevent.EventType
	}{
		{"recv-1", recvUser, deviceevent.EventTypeDirectMessageDelivered},
		{"recv-2", recvUser, deviceevent.EventTypeDirectMessageDelivered},
		{"comp-1", senderUser, deviceevent.EventTypeDirectMessageSync},
	}
	for i, w := range want {
		e := store.entries[i]
		assert.Equal(t, w.device, e.DeviceID)
		assert.Equal(t, w.user, e.UserID)
		assert.Equal(t, string(w.eventType), e.EventType)
		assert.Equal(t, clientMsgID+":"+w.device+":"+string(w.eventType), e.IdempotencyKey)
	}
	assert.Equal(t, "client-msg-1:recv-1:DIRECT_MESSAGE_DELIVERED", store.entries[0].IdempotencyKey)
	assert.Equal(t, "client-msg-1:comp-1:DIRECT_MESSAGE_SYNC", store.entries[2].IdempotencyKey)
}

func TestPersistThenEmit_UsesStoreSeqAndReplayDecodesSamePayload(t *testing.T) {
	store := &fakeStore{}
	svc, router := newService(store)

	p, err := svc.Persist(context.Background(), input(false, fullEnvelopes()))
	require.NoError(t, err)
	assert.Empty(t, router.byKey(), "nothing emitted before Emit")

	svc.Emit(context.Background(), p)

	routes := router.byKey()
	require.Len(t, routes, 3)
	assert.NotContains(t, routes, originDev+"|DIRECT_MESSAGE_SYNC")

	mappings := map[string]func(deviceevent.DeviceEvent) any{}
	decoders := map[string]func([]byte) (any, error){}
	for _, m := range append(directmessagedelivery.WireMappings(), directmessagesendersync.WireMappings()...) {
		mappings[string(m.EventType)] = m.Transformer
		decoders[string(m.EventType)] = m.DecodePayload
	}

	for i, e := range store.entries {
		r, ok := routes[e.DeviceID+"|"+e.EventType]
		require.Truef(t, ok, "no emit for %s %s", e.DeviceID, e.EventType)
		data := r.wire["data"].(map[string]any)
		assert.Equal(t, float64(100+i), data["deviceEventSeq"], "deviceEventSeq is the store-assigned seq")
		assert.Equal(t, serverMsgID, data["messageId"])
		assert.Equal(t, e.UserID, r.userID)

		// The stored payload is the INTERNAL struct JSON: decoding it the
		// way replay does must reproduce the realtime wire exactly.
		decoded, err := decoders[e.EventType](e.Payload)
		require.NoError(t, err)
		replayed := mappings[e.EventType](deviceevent.DeviceEvent{DeviceSeq: int64(100 + i), Payload: decoded})
		assert.Equal(t, r.wire, toMap(replayed))

		var raw map[string]any
		require.NoError(t, json.Unmarshal(e.Payload, &raw))
		assert.NotContains(t, raw, "event", "store payload is not the wire envelope")
		assert.NotContains(t, raw, "deviceEventSeq")
	}

	recv := routes["recv-1|DIRECT_MESSAGE_DELIVERED"].wire["data"].(map[string]any)
	assert.Equal(t, "ct-r1", recv["ciphertext"])
	assert.Equal(t, "Ada", recv["displayName"])
	assert.NotContains(t, recv, "canSeen")

	comp := routes["comp-1|DIRECT_MESSAGE_SYNC"].wire["data"].(map[string]any)
	assert.Equal(t, "ct-c1", comp["ciphertext"])
	assert.Equal(t, true, comp["canSeen"])
	assert.Equal(t, originDev, comp["senderDeviceId"])
}

func TestPersist_Blocked_OnlyCompanionSyncWithCanSeenFalse(t *testing.T) {
	store := &fakeStore{}
	svc, router := newService(store)

	p, err := svc.Persist(context.Background(), input(true, fullEnvelopes()))
	require.NoError(t, err)

	require.Equal(t, 1, store.calls)
	require.Len(t, store.entries, 1)
	e := store.entries[0]
	assert.Equal(t, "comp-1", e.DeviceID)
	assert.Equal(t, string(deviceevent.EventTypeDirectMessageSync), e.EventType)
	var payload deviceevent.DirectMessageSyncPayload
	require.NoError(t, json.Unmarshal(e.Payload, &payload))
	assert.False(t, payload.CanSeen)

	svc.Emit(context.Background(), p)
	routes := router.byKey()
	require.Len(t, routes, 1)
	data := routes["comp-1|DIRECT_MESSAGE_SYNC"].wire["data"].(map[string]any)
	assert.Equal(t, false, data["canSeen"])
}

func TestPersist_NoValidTargets_SkipsRPC(t *testing.T) {
	for name, tc := range map[string]struct {
		blocked   bool
		envelopes []directmessage.MessageEnvelope
	}{
		"only originating companion": {false, []directmessage.MessageEnvelope{
			{IsSenderCompanion: true, DeviceID: originDev, Ciphertext: "ct"},
		}},
		"blocked without companions": {true, []directmessage.MessageEnvelope{
			{DeviceID: "recv-1", Ciphertext: "ct"},
		}},
		"blank envelopes": {false, []directmessage.MessageEnvelope{
			{DeviceID: "recv-1"}, {DeviceID: "", Ciphertext: "ct"},
		}},
	} {
		t.Run(name, func(t *testing.T) {
			store := &fakeStore{}
			svc, router := newService(store)

			p, err := svc.Persist(context.Background(), input(tc.blocked, tc.envelopes))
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

	p, err := svc.Persist(context.Background(), input(false, fullEnvelopes()))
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

			p, err := svc.Persist(context.Background(), input(false, fullEnvelopes()))
			require.Error(t, err)

			svc.Emit(context.Background(), p)
			assert.Empty(t, router.byKey())
		})
	}
}

func TestPersist_SameDeviceAsReceiverAndCompanion_MatchedByIndex(t *testing.T) {
	store := &fakeStore{}
	svc, router := newService(store)

	p, err := svc.Persist(context.Background(), input(false, []directmessage.MessageEnvelope{
		{DeviceID: "shared", Ciphertext: "ct-recv"},
		{IsSenderCompanion: true, DeviceID: "shared", Ciphertext: "ct-comp"},
	}))
	require.NoError(t, err)
	require.Len(t, store.entries, 2)
	assert.NotEqual(t, store.entries[0].IdempotencyKey, store.entries[1].IdempotencyKey)

	svc.Emit(context.Background(), p)
	routes := router.byKey()
	assert.Equal(t, float64(100), routes["shared|DIRECT_MESSAGE_DELIVERED"].wire["data"].(map[string]any)["deviceEventSeq"])
	assert.Equal(t, float64(101), routes["shared|DIRECT_MESSAGE_SYNC"].wire["data"].(map[string]any)["deviceEventSeq"])
}

func TestPersist_DuplicateReceiverDevice_PersistedOnce(t *testing.T) {
	store := &fakeStore{}
	svc, _ := newService(store)

	_, err := svc.Persist(context.Background(), input(false, []directmessage.MessageEnvelope{
		{DeviceID: "recv-1", Ciphertext: "first"},
		{DeviceID: "recv-1", Ciphertext: "second"},
	}))
	require.NoError(t, err)
	require.Len(t, store.entries, 1)
	var payload deviceevent.DirectMessageDeliveredPayload
	require.NoError(t, json.Unmarshal(store.entries[0].Payload, &payload))
	assert.Equal(t, "first", payload.Ciphertext)
}
