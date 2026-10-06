package directmessagedeleteforeveryonesync

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"socket-gateway-service/internal/application/port"
	"socket-gateway-service/internal/application/service/directmessagedeleteforeveryonepersist"
	"socket-gateway-service/internal/application/service/directmessagedeleteforeveryonesync"
	"socket-gateway-service/internal/application/service/directmessagedeleteforeveryonesyncvalidator"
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
func (f fakeErrors) EmitNotFound(context.Context, string) error     { return nil }
func (f fakeErrors) EmitAccessDenied(context.Context, string) error { return nil }
func (f fakeErrors) EmitAccessTokenExpired(context.Context, string) error {
	return nil
}

const socketID = "sock-1"

var (
	receiverID = uuid.Must(uuid.NewV7()).String()
	recvDev1   = uuid.Must(uuid.NewV7()).String()
	recvDev2   = uuid.Must(uuid.NewV7()).String()
	compDev    = uuid.Must(uuid.NewV7()).String()
	originDev  = uuid.Must(uuid.NewV7()).String()
	senderID   = "sender-user"
	chatID     = strings.Repeat("c", 24)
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
	persist := directmessagedeleteforeveryonepersist.NewService(store,
		directmessagedeleteforeveryonesync.NewService(ed),
	)
	sessions := socketsession.NewSocketSessionStore()
	sessions.Set(socketID, socketsession.UserSessionData{UserID: senderID, DeviceID: originDev})

	h := NewHandler(
		directmessagedeleteforeveryonesyncvalidator.NewService(),
		persist,
		router,
		fakeErrors{rec: rec},
		sessions,
	)
	return fixture{h: h, rec: rec, store: store}
}

func ct(s string) string { return base64.StdEncoding.EncodeToString([]byte(s)) }

func deletePayload(messages ...map[string]any) map[string]any {
	return map[string]any{
		"chatId":     chatID,
		"receiverId": receiverID,
		"messages":   messages,
	}
}

func msg(deviceID string, companion bool) map[string]any {
	return map[string]any{"deviceId": deviceID, "isSenderCompanion": companion, "ciphertext": ct("ct-" + deviceID)}
}

func fullPayload() map[string]any {
	return deletePayload(msg(recvDev1, false), msg(compDev, true), msg(recvDev2, false), msg(originDev, true))
}

func TestHandle_Success_AppendThenAckThenEmit(t *testing.T) {
	f := newFixture(nil)

	require.NoError(t, f.h.handle(context.Background(), socketID, []any{fullPayload()}))

	log := f.rec.log()
	require.Equal(t, []string{"append", "ack"}, log[:2], "one AppendBatch, then the ack")
	assert.ElementsMatch(t, []string{
		"emit:" + receiverID + ":" + recvDev1,
		"emit:" + senderID + ":" + compDev,
		"emit:" + receiverID + ":" + recvDev2,
	}, log[2:])

	require.Len(t, f.store.entries, 3)
	wantUsers := []string{receiverID, senderID, receiverID}
	for i, e := range f.store.entries {
		assert.Equal(t, wantUsers[i], e.UserID)
		assert.Equal(t, "DIRECT_MESSAGE_DELETED_FOR_EVERYONE", e.EventType)
		assert.Empty(t, e.IdempotencyKey)
	}

	ack := f.rec.acks[0]
	assert.Equal(t, event.DirectMessageDeleteForEveryoneSyncAck, ack["event"])
	assert.Equal(t, map[string]any{"chatId": chatID}, ack["data"])

	for key, wire := range f.rec.emits {
		assert.Equal(t, "DIRECT_MESSAGE_DELETED_FOR_EVERYONE", wire["event"], key)
	}
	comp := f.rec.emits["emit:"+senderID+":"+compDev]["data"].(map[string]any)
	assert.Equal(t, float64(501), comp["deviceEventSeq"])
	assert.Equal(t, senderID, comp["senderId"])
	assert.Equal(t, originDev, comp["senderDeviceId"])
}

func TestHandle_AppendFailure_NoAckNoEmit(t *testing.T) {
	f := newFixture(port.ErrGRPCUnavailable)

	err := f.h.handle(context.Background(), socketID, []any{fullPayload()})
	require.Error(t, err, "returned error becomes INTERNAL_SERVER_ERROR in WithErrorRecovery")
	assert.ErrorIs(t, err, port.ErrGRPCUnavailable)

	assert.Equal(t, []string{"append"}, f.rec.log())
	assert.Empty(t, f.rec.acks)
	assert.Empty(t, f.rec.emits)
}

func TestHandle_OnlyOriginatingCompanion_AckWithoutRPC(t *testing.T) {
	f := newFixture(nil)

	require.NoError(t, f.h.handle(context.Background(), socketID, []any{deletePayload(msg(originDev, true))}))

	assert.Equal(t, []string{"ack"}, f.rec.log())
	assert.Empty(t, f.store.entries)
}

func TestHandle_OriginatingDeviceExcludedOnlyAsCompanion(t *testing.T) {
	f := newFixture(nil)

	require.NoError(t, f.h.handle(context.Background(), socketID, []any{
		deletePayload(msg(originDev, false), msg(originDev, true)),
	}))

	assert.Equal(t, []string{"append", "ack", "emit:" + receiverID + ":" + originDev}, f.rec.log())
	require.Len(t, f.store.entries, 1)
	assert.Equal(t, receiverID, f.store.entries[0].UserID)
}

func TestHandle_InvalidPayload_BadRequestOnly(t *testing.T) {
	f := newFixture(nil)

	require.NoError(t, f.h.handle(context.Background(), socketID, []any{map[string]any{"chatId": "x"}}))

	assert.Equal(t, []string{"bad_request"}, f.rec.log())
}
