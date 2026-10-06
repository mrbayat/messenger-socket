package directmessagesend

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
	"socket-gateway-service/internal/application/service/directmessagedelivery"
	"socket-gateway-service/internal/application/service/directmessageresponse"
	"socket-gateway-service/internal/application/service/directmessagesendersync"
	"socket-gateway-service/internal/application/service/directmessagesendpersist"
	"socket-gateway-service/internal/application/service/directmessagevalidator"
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

type fakeNotification struct{ rec *recorder }

func (f fakeNotification) Process(context.Context, string, string, string, string, string) {
	f.rec.add("notify")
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

type fixedID string

func (f fixedID) NewMessageID() string { return string(f) }

const socketID = "sock-1"

var (
	clientMsgID = uuid.Must(uuid.NewV7()).String()
	receiverID  = uuid.Must(uuid.NewV7()).String()
	recvDev1    = uuid.Must(uuid.NewV7()).String()
	recvDev2    = uuid.Must(uuid.NewV7()).String()
	compDev     = uuid.Must(uuid.NewV7()).String()
	originDev   = uuid.Must(uuid.NewV7()).String()
	senderID    = "sender-user"
	serverMsgID = "server-msg-id"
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
	persist := directmessagesendpersist.NewService(store,
		directmessagedelivery.NewService(ed),
		directmessagesendersync.NewService(ed),
	)
	sessions := socketsession.NewSocketSessionStore()
	sessions.Set(socketID, socketsession.UserSessionData{UserID: senderID, DeviceID: originDev, DisplayName: "Ada"})

	h := NewHandler(
		directmessagevalidator.NewService(),
		directmessageresponse.NewService(fixedID(serverMsgID)),
		router,
		fakeBlocks{blocked: blocked},
		persist,
		fakeNotification{rec: rec},
		fakeErrors{rec: rec},
		sessions,
	)
	return fixture{h: h, rec: rec, store: store}
}

func ct(s string) string { return base64.StdEncoding.EncodeToString([]byte(s)) }

func sendPayload(envelopes ...map[string]any) map[string]any {
	return map[string]any{
		"messageId":      clientMsgID,
		"messageType":    "text",
		"chatId":         strings.Repeat("c", 24),
		"timestamp":      1,
		"receiverUserId": receiverID,
		"envelopes":      envelopes,
	}
}

func env(deviceID string, companion bool) map[string]any {
	return map[string]any{"deviceId": deviceID, "isSenderCompanion": companion, "ciphertext": ct("ct-" + deviceID)}
}

func fullPayload() map[string]any {
	return sendPayload(env(recvDev1, false), env(recvDev2, false), env(compDev, true), env(originDev, true))
}

func TestHandle_Success_AppendThenAckThenEmitThenNotify(t *testing.T) {
	f := newFixture(false, nil)

	require.NoError(t, f.h.handle(context.Background(), socketID, []any{fullPayload()}))

	log := f.rec.log()
	require.Equal(t, []string{"append", "ack"}, log[:2], "one AppendBatch, then the ack")
	assert.ElementsMatch(t, []string{
		"emit:DIRECT_MESSAGE_DELIVERED:" + recvDev1,
		"emit:DIRECT_MESSAGE_DELIVERED:" + recvDev2,
		"emit:DIRECT_MESSAGE_SYNC:" + compDev,
	}, log[2:5])
	assert.Equal(t, "notify", log[5])
	assert.Len(t, log, 6)

	require.Len(t, f.store.entries, 3)
	assert.Equal(t, clientMsgID+":"+recvDev1+":DIRECT_MESSAGE_DELIVERED", f.store.entries[0].IdempotencyKey)
	assert.Equal(t, clientMsgID+":"+recvDev2+":DIRECT_MESSAGE_DELIVERED", f.store.entries[1].IdempotencyKey)
	assert.Equal(t, clientMsgID+":"+compDev+":DIRECT_MESSAGE_SYNC", f.store.entries[2].IdempotencyKey)

	ack := f.rec.acks[0]
	assert.Equal(t, event.DirectMessageSendResponse, ack["event"])
	assert.Equal(t, map[string]any{
		"chatId": strings.Repeat("c", 24), "messageId": serverMsgID, "clientMessageId": clientMsgID, "canSeen": true,
	}, ack["data"])

	delivered := f.rec.emits["emit:DIRECT_MESSAGE_DELIVERED:"+recvDev2]["data"].(map[string]any)
	assert.Equal(t, float64(501), delivered["deviceEventSeq"])
	assert.Equal(t, serverMsgID, delivered["messageId"])
	syncData := f.rec.emits["emit:DIRECT_MESSAGE_SYNC:"+compDev]["data"].(map[string]any)
	assert.Equal(t, float64(502), syncData["deviceEventSeq"])
	assert.Equal(t, true, syncData["canSeen"])
}

func TestHandle_AppendFailure_NoAckNoEmitNoNotify(t *testing.T) {
	f := newFixture(false, port.ErrGRPCUnavailable)

	err := f.h.handle(context.Background(), socketID, []any{fullPayload()})
	require.Error(t, err, "returned error becomes INTERNAL_SERVER_ERROR in WithErrorRecovery")
	assert.ErrorIs(t, err, port.ErrGRPCUnavailable)

	assert.Equal(t, []string{"append"}, f.rec.log())
	assert.Empty(t, f.rec.acks)
	assert.Empty(t, f.rec.emits)
}

func TestHandle_Blocked_OnlySyncWithCanSeenFalseAndNoNotify(t *testing.T) {
	f := newFixture(true, nil)

	require.NoError(t, f.h.handle(context.Background(), socketID, []any{fullPayload()}))

	assert.Equal(t, []string{"append", "ack", "emit:DIRECT_MESSAGE_SYNC:" + compDev}, f.rec.log())
	require.Len(t, f.store.entries, 1)
	assert.Equal(t, "DIRECT_MESSAGE_SYNC", f.store.entries[0].EventType)
	assert.Equal(t, false, f.rec.acks[0]["data"].(map[string]any)["canSeen"])
	assert.Equal(t, false, f.rec.emits["emit:DIRECT_MESSAGE_SYNC:"+compDev]["data"].(map[string]any)["canSeen"])
}

func TestHandle_Blocked_NoCompanions_AckWithoutRPC(t *testing.T) {
	f := newFixture(true, nil)

	require.NoError(t, f.h.handle(context.Background(), socketID, []any{
		sendPayload(env(recvDev1, false), env(originDev, true)),
	}))

	assert.Equal(t, []string{"ack"}, f.rec.log())
	assert.Equal(t, false, f.rec.acks[0]["data"].(map[string]any)["canSeen"])
}

func TestHandle_OnlyOriginatingCompanion_NoRPCNoEmit(t *testing.T) {
	f := newFixture(false, nil)

	require.NoError(t, f.h.handle(context.Background(), socketID, []any{
		sendPayload(env(originDev, true)),
	}))

	assert.Equal(t, []string{"ack", "notify"}, f.rec.log())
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
