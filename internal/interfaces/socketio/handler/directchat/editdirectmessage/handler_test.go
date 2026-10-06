package editdirectmessage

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
	"socket-gateway-service/internal/application/service/editdirectmessagedelivery"
	"socket-gateway-service/internal/application/service/editdirectmessagepersist"
	"socket-gateway-service/internal/application/service/editdirectmessagesendersync"
	"socket-gateway-service/internal/application/service/editdirectmessagevalidator"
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
func (f *fakeRouter) RouteToDevice(_ context.Context, _, deviceID string, payload any) error {
	wire := toMap(payload)
	key := "emit:" + wire["event"].(string) + ":" + deviceID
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

type fakeBlocks struct{ blocked bool }

func (f fakeBlocks) ListBlockedUsers(context.Context, string) (map[string]struct{}, error) {
	return nil, nil
}
func (f fakeBlocks) IsBlocked(context.Context, string, string) (bool, error) { return f.blocked, nil }
func (f fakeBlocks) IsEitherBlocked(context.Context, string, string) (bool, error) {
	return f.blocked, nil
}
func (f fakeBlocks) IsEitherBlockedMany(context.Context, string, []string) (map[string]bool, error) {
	return nil, nil
}
func (f fakeBlocks) IsBlockedByMany(context.Context, string, []string) (map[string]bool, error) {
	return nil, nil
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
	messageID  = uuid.Must(uuid.NewV7()).String()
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

func newFixture(blocked bool, storeErr error) fixture {
	rec := &recorder{emits: map[string]map[string]any{}}
	router := &fakeRouter{rec: rec}
	store := &fakeStore{rec: rec, err: storeErr}
	ed := eventdispatcher.NewService(router)
	persist := editdirectmessagepersist.NewService(store,
		editdirectmessagedelivery.NewService(ed),
		editdirectmessagesendersync.NewService(ed),
	)
	sessions := socketsession.NewSocketSessionStore()
	sessions.Set(socketID, socketsession.UserSessionData{UserID: senderID, DeviceID: originDev})

	h := NewHandler(
		editdirectmessagevalidator.NewService(),
		router,
		fakeBlocks{blocked: blocked},
		persist,
		fakeErrors{rec: rec},
		sessions,
	)
	return fixture{h: h, rec: rec, store: store}
}

func ct(s string) string { return base64.StdEncoding.EncodeToString([]byte(s)) }

func editPayload(envelopes ...map[string]any) map[string]any {
	return map[string]any{
		"messageId":      messageID,
		"chatId":         chatID,
		"receiverUserId": receiverID,
		"envelopes":      envelopes,
	}
}

func env(deviceID string, companion bool) map[string]any {
	return map[string]any{"deviceId": deviceID, "isSenderCompanion": companion, "ciphertext": ct("ct-" + deviceID)}
}

func fullPayload() map[string]any {
	return editPayload(env(recvDev1, false), env(recvDev2, false), env(compDev, true), env(originDev, true))
}

func TestHandle_Success_AppendThenAckThenEmit(t *testing.T) {
	f := newFixture(false, nil)

	require.NoError(t, f.h.handle(context.Background(), socketID, []any{fullPayload()}))

	log := f.rec.log()
	require.Equal(t, []string{"append", "ack"}, log[:2], "one AppendBatch, then the ack")
	assert.ElementsMatch(t, []string{
		"emit:EDIT_DIRECT_MESSAGE:" + recvDev1,
		"emit:EDIT_DIRECT_MESSAGE:" + recvDev2,
		"emit:EDIT_DIRECT_MESSAGE_SYNC:" + compDev,
	}, log[2:])

	require.Len(t, f.store.entries, 3)
	for _, e := range f.store.entries {
		assert.Empty(t, e.IdempotencyKey, "edit never sends an idempotency key")
	}
	assert.Equal(t, "DIRECT_MESSAGE_EDITED", f.store.entries[0].EventType)
	assert.Equal(t, receiverID, f.store.entries[0].UserID)
	assert.Equal(t, "EDIT_DIRECT_MESSAGE_SYNC", f.store.entries[2].EventType)
	assert.Equal(t, senderID, f.store.entries[2].UserID)

	ack := f.rec.acks[0]
	assert.Equal(t, event.EditDirectMessageResponse, ack["event"])
	assert.Equal(t, map[string]any{"chatId": chatID, "messageId": messageID}, ack["data"])

	recv := f.rec.emits["emit:EDIT_DIRECT_MESSAGE:"+recvDev2]["data"].(map[string]any)
	assert.Equal(t, float64(501), recv["deviceEventSeq"])
	assert.Equal(t, messageID, recv["messageId"])
	assert.Equal(t, senderID, recv["senderUserId"])
	comp := f.rec.emits["emit:EDIT_DIRECT_MESSAGE_SYNC:"+compDev]["data"].(map[string]any)
	assert.Equal(t, float64(502), comp["deviceEventSeq"])
	assert.NotContains(t, comp, "senderUserId")
}

func TestHandle_AppendFailure_NoAckNoEmit(t *testing.T) {
	f := newFixture(false, port.ErrGRPCUnavailable)

	err := f.h.handle(context.Background(), socketID, []any{fullPayload()})
	require.Error(t, err, "returned error becomes INTERNAL_SERVER_ERROR in WithErrorRecovery")
	assert.ErrorIs(t, err, port.ErrGRPCUnavailable)

	assert.Equal(t, []string{"append"}, f.rec.log())
	assert.Empty(t, f.rec.acks)
	assert.Empty(t, f.rec.emits)
}

func TestHandle_Blocked_OnlySyncAndSameAck(t *testing.T) {
	f := newFixture(true, nil)

	require.NoError(t, f.h.handle(context.Background(), socketID, []any{fullPayload()}))

	assert.Equal(t, []string{"append", "ack", "emit:EDIT_DIRECT_MESSAGE_SYNC:" + compDev}, f.rec.log())
	require.Len(t, f.store.entries, 1)
	assert.Equal(t, "EDIT_DIRECT_MESSAGE_SYNC", f.store.entries[0].EventType)
	assert.Empty(t, f.store.entries[0].IdempotencyKey)
	assert.Equal(t, map[string]any{"chatId": chatID, "messageId": messageID}, f.rec.acks[0]["data"])
}

func TestHandle_Blocked_NoCompanions_AckWithoutRPC(t *testing.T) {
	f := newFixture(true, nil)

	require.NoError(t, f.h.handle(context.Background(), socketID, []any{
		editPayload(env(recvDev1, false), env(originDev, true)),
	}))

	assert.Equal(t, []string{"ack"}, f.rec.log())
}

func TestHandle_OnlyOriginatingCompanion_AckWithoutRPC(t *testing.T) {
	f := newFixture(false, nil)

	require.NoError(t, f.h.handle(context.Background(), socketID, []any{
		editPayload(env(originDev, true)),
	}))

	assert.Equal(t, []string{"ack"}, f.rec.log())
	assert.Empty(t, f.store.entries)
}

func TestHandle_OriginatingDeviceNeverPersistedOrEmitted(t *testing.T) {
	f := newFixture(false, nil)

	require.NoError(t, f.h.handle(context.Background(), socketID, []any{fullPayload()}))

	for _, e := range f.store.entries {
		assert.NotEqual(t, originDev, e.DeviceID)
	}
	for key := range f.rec.emits {
		assert.NotContains(t, key, originDev)
	}
}

func TestHandle_InvalidPayload_BadRequestOnly(t *testing.T) {
	f := newFixture(false, nil)

	require.NoError(t, f.h.handle(context.Background(), socketID, []any{map[string]any{"messageId": "x"}}))

	assert.Equal(t, []string{"bad_request"}, f.rec.log())
}
