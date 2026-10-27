package chatlockstatesync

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
	"socket-gateway-service/internal/application/service/chatlockstatesync"
	"socket-gateway-service/internal/application/service/chatlockstatesyncpersist"
	"socket-gateway-service/internal/application/service/eventdispatcher"
	"socket-gateway-service/internal/application/socketsession"
	"socket-gateway-service/internal/domain/deviceeventstore"
	"socket-gateway-service/internal/domain/event"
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

type fakeErrors struct{ rec *recorder }

func (f fakeErrors) EmitBadRequest(context.Context, string) error {
	f.rec.add("bad_request")
	return nil
}
func (f fakeErrors) EmitInternalError(context.Context, string) error {
	f.rec.add("internal_error")
	return nil
}
func (f fakeErrors) EmitNotFound(context.Context, string) error { return nil }
func (f fakeErrors) EmitAccessDenied(context.Context, string) error {
	f.rec.add("access_denied")
	return nil
}
func (f fakeErrors) EmitAccessTokenExpired(context.Context, string) error {
	return nil
}

const socketID = "sock-1"

var (
	compDev1  = uuid.Must(uuid.NewV7()).String()
	compDev2  = uuid.Must(uuid.NewV7()).String()
	originDev = uuid.Must(uuid.NewV7()).String()
	userID    = "user-1"
)

type fixture struct {
	h     *Handler
	rec   *recorder
	store *fakeStore
}

func newFixture(storeErr error) fixture {
	rec := &recorder{emits: map[string]map[string]any{}}
	router := &fakeRouter{rec: rec}
	store := &fakeStore{rec: rec, err: storeErr}
	ed := eventdispatcher.NewService(router)
	persist := chatlockstatesyncpersist.NewService(store, chatlockstatesync.NewService(ed))
	sessions := socketsession.NewSocketSessionStore()
	sessions.Set(socketID, socketsession.UserSessionData{UserID: userID, DeviceID: originDev, Role: "user.mobile"})

	h := NewHandler(
		persist,
		router,
		fakeErrors{rec: rec},
		sessions,
	)
	return fixture{h: h, rec: rec, store: store}
}

func ct(s string) string { return base64.StdEncoding.EncodeToString([]byte(s)) }

// lockStatePayload builds the TOP-LEVEL array inbound shape.
func lockStatePayload(deviceIDs ...string) []any {
	items := make([]any, 0, len(deviceIDs))
	for _, d := range deviceIDs {
		items = append(items, map[string]any{"deviceId": d, "ciphertext": ct("ct-" + d)})
	}
	return items
}

func TestDecode_TopLevelArray(t *testing.T) {
	raw := `[{"deviceId":"d1","ciphertext":"c1"},{"deviceId":"d2","ciphertext":"c2"}]`
	for name, arg := range map[string]any{
		"string":  raw,
		"bytes":   []byte(raw),
		"decoded": lockStatePayload("d1", "d2"),
	} {
		t.Run(name, func(t *testing.T) {
			p, ok := decode([]any{arg})
			require.True(t, ok)
			require.Len(t, p, 2)
			assert.Equal(t, "d1", p[0].DeviceID)
			assert.Equal(t, "d2", p[1].DeviceID)
		})
	}

	_, ok := decode([]any{map[string]any{"deviceId": "d1", "ciphertext": "c1"}})
	assert.False(t, ok, "an object is not the array inbound shape")
}

func TestHandle_Success_AppendThenAckThenEmit(t *testing.T) {
	f := newFixture(nil)

	require.NoError(t, f.h.handle(context.Background(), socketID, []any{lockStatePayload(compDev1, compDev2)}))

	log := f.rec.log()
	require.Equal(t, []string{"append", "ack"}, log[:2], "one AppendBatch, then the ack")
	assert.ElementsMatch(t, []string{
		"emit:" + userID + ":" + compDev1,
		"emit:" + userID + ":" + compDev2,
	}, log[2:])

	require.Len(t, f.store.entries, 2)
	for _, e := range f.store.entries {
		assert.Equal(t, userID, e.UserID)
		assert.Equal(t, "chat:lock:state:sync", e.EventType)
		assert.Empty(t, e.IdempotencyKey)
		var raw map[string]any
		require.NoError(t, json.Unmarshal(e.Payload, &raw))
		assert.Contains(t, raw, "syncedAt", "syncedAt is persisted")
	}

	ack := f.rec.acks[0]
	assert.Equal(t, event.ChatLockStateAck, ack["event"])
	assert.Equal(t, map[string]any{}, ack["data"])

	wire := f.rec.emits["emit:"+userID+":"+compDev2]
	assert.Equal(t, "chat:lock:state:sync", wire["event"])
	assert.Equal(t, map[string]any{
		"deviceEventSeq": float64(501),
		"senderDeviceId": originDev,
		"ciphertext":     ct("ct-" + compDev2),
	}, wire["data"], "exactly the three wire fields; no syncedAt, no chatId")
}

func TestHandle_AppendFailure_NoAckNoEmit(t *testing.T) {
	f := newFixture(port.ErrGRPCUnavailable)

	err := f.h.handle(context.Background(), socketID, []any{lockStatePayload(compDev1, compDev2)})
	require.Error(t, err, "returned error becomes INTERNAL_SERVER_ERROR in WithErrorRecovery")
	assert.ErrorIs(t, err, port.ErrGRPCUnavailable)

	assert.Equal(t, []string{"append"}, f.rec.log())
	assert.Empty(t, f.rec.acks)
	assert.Empty(t, f.rec.emits)
}

func TestHandle_OriginatingDeviceExcluded(t *testing.T) {
	f := newFixture(nil)

	require.NoError(t, f.h.handle(context.Background(), socketID, []any{lockStatePayload(originDev, compDev1)}))

	assert.Equal(t, []string{"append", "ack", "emit:" + userID + ":" + compDev1}, f.rec.log())
	require.Len(t, f.store.entries, 1)
	assert.Equal(t, compDev1, f.store.entries[0].DeviceID)
}

func TestHandle_OnlyOriginatingDevice_AckWithoutRPC(t *testing.T) {
	f := newFixture(nil)

	require.NoError(t, f.h.handle(context.Background(), socketID, []any{lockStatePayload(originDev)}))

	assert.Equal(t, []string{"ack"}, f.rec.log())
	assert.Empty(t, f.store.entries)
	assert.Equal(t, map[string]any{}, f.rec.acks[0]["data"])
}

func TestHandle_InvalidPayload_BadRequestOnly(t *testing.T) {
	f := newFixture(nil)

	require.NoError(t, f.h.handle(context.Background(), socketID, []any{[]any{}}))

	assert.Equal(t, []string{"bad_request"}, f.rec.log())
}

func TestHandle_NonMobile_AccessDenied(t *testing.T) {
	f := newFixture(nil)
	f.h.sessions.Set(socketID, socketsession.UserSessionData{UserID: userID, DeviceID: originDev, Role: "user.web"})

	require.NoError(t, f.h.handle(context.Background(), socketID, []any{lockStatePayload(compDev1)}))

	assert.Equal(t, []string{"access_denied"}, f.rec.log())
	assert.Empty(t, f.store.entries)
	assert.Empty(t, f.rec.acks)
}
