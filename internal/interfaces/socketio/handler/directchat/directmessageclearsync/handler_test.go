package directmessageclearsync

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"sync"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"socket-gateway-service/internal/application/port"
	"socket-gateway-service/internal/application/service/directmessageclearpersist"
	"socket-gateway-service/internal/application/service/directmessageclearsync"
	"socket-gateway-service/internal/application/service/directmessageclearsyncvalidator"
	"socket-gateway-service/internal/application/service/eventdispatcher"
	"socket-gateway-service/internal/application/socketsession"
	"socket-gateway-service/internal/domain/deviceeventstore"
	"socket-gateway-service/internal/domain/event"
	"socket-gateway-service/internal/domain/messagestate"
	"socket-gateway-service/internal/domain/routing"
)

// recorder is the single ordered log shared by every fake, so tests can
// assert the cross-dependency order (append → ack → emits).
type recorder struct {
	mu      sync.Mutex
	entries []string
	acks    []map[string]any
	emits   map[string]map[string]any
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

type fakeRouter struct{ rec *recorder }

func (f *fakeRouter) EmitLocal(_ context.Context, _ string, payload any) error {
	f.rec.mu.Lock()
	f.rec.acks = append(f.rec.acks, toMap(payload))
	f.rec.mu.Unlock()
	f.rec.add("ack")
	return nil
}
func (f *fakeRouter) RouteToUser(context.Context, string, any) error    { return nil }
func (f *fakeRouter) RouteToUsers(context.Context, []string, any) error { return nil }
func (f *fakeRouter) Route(context.Context, routing.OutboundMessage) (routing.DeliveryOutcome, error) {
	return routing.DeliveryOutcome{}, nil
}
func (f *fakeRouter) RouteToDevice(_ context.Context, userID, deviceID string, payload any) error {
	wire := toMap(payload)
	key := "emit:" + userID + ":" + deviceID
	f.rec.mu.Lock()
	f.rec.emits[key] = wire
	f.rec.mu.Unlock()
	f.rec.add(key)
	return nil
}

type fakeStore struct {
	rec     *recorder
	err     error
	entries []deviceeventstore.AppendEntry
}

func (s *fakeStore) LoadBatch(context.Context, string, int64) (port.LoadBatchResult, error) {
	return port.LoadBatchResult{}, errors.New("not used")
}

func (s *fakeStore) AppendBatch(_ context.Context, entries []deviceeventstore.AppendEntry) ([]deviceeventstore.AppendedEvent, error) {
	s.rec.add("append")
	s.entries = append([]deviceeventstore.AppendEntry(nil), entries...)
	if s.err != nil {
		return nil, s.err
	}
	out := make([]deviceeventstore.AppendedEvent, len(entries))
	for i, e := range entries {
		out[i] = deviceeventstore.AppendedEvent{DeviceID: e.DeviceID, DeviceSeq: int64(500 + i)}
	}
	return out, nil
}

type fakeChatStates struct {
	rec            *recorder
	err            error
	userID, chatID string
}

func (f *fakeChatStates) GetChatStates(context.Context, string, int64) (messagestate.ChatStatesPage, error) {
	panic("unexpected GetChatStates")
}

func (f *fakeChatStates) GetChatState(context.Context, string, string) (messagestate.ChatState, error) {
	panic("unexpected GetChatState")
}

func (f *fakeChatStates) DeleteChatState(_ context.Context, userID, chatID string) error {
	f.rec.add("delete_chat_state")
	f.userID, f.chatID = userID, chatID
	return f.err
}

type fakeErrors struct{ rec *recorder }

func (f fakeErrors) EmitBadRequest(context.Context, string) error {
	f.rec.add("bad_request")
	return nil
}
func (f fakeErrors) EmitInternalError(context.Context, string) error {
	f.rec.add("internal_error")
	return nil
}
func (f fakeErrors) EmitNotFound(context.Context, string) error     { return nil }
func (f fakeErrors) EmitAccessDenied(context.Context, string) error { return nil }
func (f fakeErrors) EmitAccessTokenExpired(context.Context, string) error {
	return nil
}

const socketID = "sock-1"

var (
	compDev1  = uuid.Must(uuid.NewV7()).String()
	compDev2  = uuid.Must(uuid.NewV7()).String()
	originDev = uuid.Must(uuid.NewV7()).String()
	userID    = "user-1"
	chatID    = "chat-0123456789abcdef"
)

type fixture struct {
	h          *Handler
	rec        *recorder
	store      *fakeStore
	chatStates *fakeChatStates
}

func newFixture(storeErr error) fixture {
	return newFixtureWith(nil, storeErr)
}

func newFixtureWith(chatStateErr, storeErr error) fixture {
	rec := &recorder{emits: map[string]map[string]any{}}
	router := &fakeRouter{rec: rec}
	store := &fakeStore{rec: rec, err: storeErr}
	chatStates := &fakeChatStates{rec: rec, err: chatStateErr}
	ed := eventdispatcher.NewService(router)
	persist := directmessageclearpersist.NewService(store,
		directmessageclearsync.NewService(ed),
	)
	sessions := socketsession.NewSocketSessionStore()
	sessions.Set(socketID, socketsession.UserSessionData{UserID: userID, DeviceID: originDev})

	h := NewHandler(
		directmessageclearsyncvalidator.NewService(),
		chatStates,
		persist,
		router,
		fakeErrors{rec: rec},
		sessions,
	)
	return fixture{h: h, rec: rec, store: store, chatStates: chatStates}
}

func ct(s string) string { return base64.StdEncoding.EncodeToString([]byte(s)) }

// clearPayload builds the { chatId, messages } inbound shape.
func clearPayload(deviceIDs ...string) map[string]any {
	items := make([]any, 0, len(deviceIDs))
	for _, d := range deviceIDs {
		items = append(items, map[string]any{"deviceId": d, "ciphertext": ct("ct-" + d)})
	}
	return map[string]any{"chatId": chatID, "messages": items}
}

func TestDecode_Object(t *testing.T) {
	raw := `{"chatId":"c","messages":[{"deviceId":"d1","ciphertext":"c1"},{"deviceId":"d2","ciphertext":"c2"}]}`
	decoded := clearPayload("d1", "d2")
	decoded["chatId"] = "c"
	for name, arg := range map[string]any{
		"string":  raw,
		"bytes":   []byte(raw),
		"decoded": decoded,
	} {
		t.Run(name, func(t *testing.T) {
			p, ok := decode([]any{arg})
			require.True(t, ok)
			assert.Equal(t, "c", p.ChatID)
			require.Len(t, p.Messages, 2)
			assert.Equal(t, "d1", p.Messages[0].DeviceID)
			assert.Equal(t, "d2", p.Messages[1].DeviceID)
		})
	}

	_, ok := decode([]any{[]any{map[string]any{"deviceId": "d1", "ciphertext": "c1"}}})
	assert.False(t, ok, "the old top-level array shape is rejected")
}

func TestHandle_Success_DeleteStateThenAppendThenAckThenEmit(t *testing.T) {
	f := newFixture(nil)

	require.NoError(t, f.h.handle(context.Background(), socketID, []any{clearPayload(compDev1, compDev2)}))

	log := f.rec.log()
	require.Equal(t, []string{"delete_chat_state", "append", "ack"}, log[:3], "chat state first, one AppendBatch, then the ack")
	assert.ElementsMatch(t, []string{
		"emit:" + userID + ":" + compDev1,
		"emit:" + userID + ":" + compDev2,
	}, log[3:])
	assert.Equal(t, userID, f.chatStates.userID)
	assert.Equal(t, chatID, f.chatStates.chatID)

	require.Len(t, f.store.entries, 2)
	for _, e := range f.store.entries {
		assert.Equal(t, userID, e.UserID)
		assert.Equal(t, "DIRECT_MESSAGE_CLEARED", e.EventType)
		assert.Empty(t, e.IdempotencyKey)
		var raw map[string]any
		require.NoError(t, json.Unmarshal(e.Payload, &raw))
		assert.Contains(t, raw, "clearedAt", "clearedAt is persisted")
	}

	ack := f.rec.acks[0]
	assert.Equal(t, event.DirectMessageClearSyncAck, ack["event"])
	assert.Equal(t, map[string]any{}, ack["data"])

	wire := f.rec.emits["emit:"+userID+":"+compDev2]
	assert.Equal(t, "DIRECT_MESSAGE_CLEAR_SYNC", wire["event"])
	assert.Equal(t, map[string]any{
		"deviceEventSeq": float64(501),
		"senderDeviceId": originDev,
		"ciphertext":     ct("ct-" + compDev2),
	}, wire["data"], "exactly the three wire fields; no clearedAt, no chatId")
}

func TestHandle_AppendFailure_NoAckNoEmit(t *testing.T) {
	f := newFixture(port.ErrGRPCUnavailable)

	err := f.h.handle(context.Background(), socketID, []any{clearPayload(compDev1, compDev2)})
	require.Error(t, err, "returned error becomes INTERNAL_SERVER_ERROR in WithErrorRecovery")
	assert.ErrorIs(t, err, port.ErrGRPCUnavailable)

	assert.Equal(t, []string{"delete_chat_state", "append"}, f.rec.log())
	assert.Empty(t, f.rec.acks)
	assert.Empty(t, f.rec.emits)
}

func TestHandle_DeleteChatStateFailure_NoPersistNoAckNoEmit(t *testing.T) {
	for name, payload := range map[string]map[string]any{
		"with messages": clearPayload(compDev1, compDev2),
		"empty":         clearPayload(),
	} {
		t.Run(name, func(t *testing.T) {
			f := newFixtureWith(port.ErrGRPCUnavailable, nil)

			err := f.h.handle(context.Background(), socketID, []any{payload})
			require.Error(t, err, "returned error becomes INTERNAL_SERVER_ERROR in WithErrorRecovery")
			assert.ErrorIs(t, err, port.ErrGRPCUnavailable)

			assert.Equal(t, []string{"delete_chat_state"}, f.rec.log())
			assert.Empty(t, f.store.entries)
			assert.Empty(t, f.rec.acks)
			assert.Empty(t, f.rec.emits)
		})
	}
}

func TestHandle_OriginatingDeviceExcluded(t *testing.T) {
	f := newFixture(nil)

	require.NoError(t, f.h.handle(context.Background(), socketID, []any{clearPayload(originDev, compDev1)}))

	assert.Equal(t, []string{"delete_chat_state", "append", "ack", "emit:" + userID + ":" + compDev1}, f.rec.log())
	require.Len(t, f.store.entries, 1)
	assert.Equal(t, compDev1, f.store.entries[0].DeviceID)
}

func TestHandle_OnlyOriginatingDevice_AckWithoutRPC(t *testing.T) {
	f := newFixture(nil)

	require.NoError(t, f.h.handle(context.Background(), socketID, []any{clearPayload(originDev)}))

	assert.Equal(t, []string{"delete_chat_state", "ack"}, f.rec.log())
	assert.Empty(t, f.store.entries)
	assert.Equal(t, map[string]any{}, f.rec.acks[0]["data"])
}

func TestHandle_EmptyMessages_DeleteStateThenAckWithoutPersist(t *testing.T) {
	for name, arg := range map[string]any{
		"decoded":          clearPayload(),
		"string empty":     `{"chatId":"` + chatID + `","messages":[]}`,
		"string null":      `{"chatId":"` + chatID + `","messages":null}`,
		"string no fields": `{"chatId":"` + chatID + `"}`,
	} {
		t.Run(name, func(t *testing.T) {
			f := newFixture(port.ErrGRPCUnavailable)

			require.NoError(t, f.h.handle(context.Background(), socketID, []any{arg}))

			assert.Equal(t, []string{"delete_chat_state", "ack"}, f.rec.log(), "no AppendBatch and no emit")
			assert.Equal(t, chatID, f.chatStates.chatID)
			assert.Empty(t, f.store.entries)
			assert.Empty(t, f.rec.emits)
			require.Len(t, f.rec.acks, 1)
			assert.Equal(t, event.DirectMessageClearSyncAck, f.rec.acks[0]["event"])
			assert.Equal(t, map[string]any{}, f.rec.acks[0]["data"])
		})
	}
}

func TestHandle_InvalidPayload_BadRequestOnly(t *testing.T) {
	noChatID := clearPayload(compDev1)
	delete(noChatID, "chatId")
	for name, arg := range map[string]any{
		"over max items":  clearPayload(compDev1, compDev2, originDev),
		"missing chatId":  noChatID,
		"old array shape": []any{},
	} {
		t.Run(name, func(t *testing.T) {
			f := newFixture(nil)

			require.NoError(t, f.h.handle(context.Background(), socketID, []any{arg}))

			assert.Equal(t, []string{"bad_request"}, f.rec.log(), "no chat-state delete on a rejected request")
		})
	}
}
