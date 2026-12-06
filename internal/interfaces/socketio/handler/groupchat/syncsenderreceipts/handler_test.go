package syncsenderreceipts

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"socket-gateway-service/internal/application/socketsession"
	syncsenderreceiptsuc "socket-gateway-service/internal/application/usecase/syncsenderreceipts"
	"socket-gateway-service/internal/domain/event"
	"socket-gateway-service/internal/domain/groupmessaging"
	"socket-gateway-service/internal/domain/routing"
)

const (
	testSocket = "sock-1"
	testUser   = "01890a5d-ac96-774b-bcce-b302099a8057"
	testGroup  = "018f0000-0000-7000-8000-000000000011"
)

type emission struct {
	socketID string
	json     string
}

type fakeDispatcher struct {
	emissions []emission
}

func (f *fakeDispatcher) EmitLocal(_ context.Context, socketID string, payload any) error {
	raw, err := json.Marshal(payload)
	if err != nil {
		panic(err)
	}
	f.emissions = append(f.emissions, emission{socketID: socketID, json: string(raw)})
	return nil
}
func (f *fakeDispatcher) RouteToUser(context.Context, string, any) error    { return nil }
func (f *fakeDispatcher) RouteToUsers(context.Context, []string, any) error { return nil }
func (f *fakeDispatcher) RouteToDevice(context.Context, string, string, any) error {
	return nil
}
func (f *fakeDispatcher) Route(context.Context, routing.OutboundMessage) (routing.DeliveryOutcome, error) {
	return routing.DeliveryOutcome{}, nil
}

type fakeSessions struct {
	socketsession.SocketSessionStore
	data  socketsession.UserSessionData
	found bool
}

func (f fakeSessions) Get(string) (socketsession.UserSessionData, bool) { return f.data, f.found }

type stubUC struct {
	last syncsenderreceiptsuc.Command
	resp groupmessaging.SyncSenderReceiptsResponse
}

func (s *stubUC) Execute(_ context.Context, cmd syncsenderreceiptsuc.Command) (groupmessaging.SyncSenderReceiptsResponse, error) {
	s.last = cmd
	return s.resp, nil
}

func TestHandle_UpdatedAfterMsZeroAndSessionIdentity(t *testing.T) {
	uc := &stubUC{resp: groupmessaging.SyncSenderReceiptsResponse{
		Items: []groupmessaging.SenderReceiptStatusItem{{
			GroupID: testGroup, MessageID: "m1", Status: 1, ExpectedRecipientCount: 3, UpdatedAtMs: 42,
		}},
		NextCursors: []groupmessaging.ReceiptSyncCursor{{GroupID: testGroup, UpdatedAfterMs: 42}},
	}}
	d := &fakeDispatcher{}
	h := NewHandler(fakeSessions{
		data:  socketsession.UserSessionData{UserID: testUser, DeviceID: "d1"},
		found: true,
	}, uc, d, nil)

	require.NoError(t, h.handle(context.Background(), testSocket, []any{map[string]any{
		"groups": []any{map[string]any{"groupId": testGroup, "updatedAfterMs": 0}},
	}}))

	assert.Equal(t, testUser, uc.last.UserID)
	require.Len(t, uc.last.Groups, 1)
	assert.Equal(t, int64(0), uc.last.Groups[0].UpdatedAfterMs)

	require.Len(t, d.emissions, 1)
	assert.Equal(t, testSocket, d.emissions[0].socketID)
	var frame map[string]any
	require.NoError(t, json.Unmarshal([]byte(d.emissions[0].json), &frame))
	assert.Equal(t, event.GroupReceiptsSyncAck, frame["event"])
	data := frame["data"].(map[string]any)
	items := data["items"].([]any)
	require.Len(t, items, 1)
	assert.EqualValues(t, 42, items[0].(map[string]any)["updatedAtMs"])
	assert.NotContains(t, items[0].(map[string]any), "deviceEventSeq")
}

func TestHandle_MissingSessionSilent(t *testing.T) {
	uc := &stubUC{}
	d := &fakeDispatcher{}
	h := NewHandler(fakeSessions{}, uc, d, nil)
	require.NoError(t, h.handle(context.Background(), testSocket, []any{map[string]any{
		"groups": []any{map[string]any{"groupId": testGroup, "updatedAfterMs": 0}},
	}}))
	assert.Empty(t, d.emissions)
	assert.Empty(t, uc.last.UserID)
}

func TestEvent(t *testing.T) {
	assert.Equal(t, "group:receipts:sync", Handler{}.Event())
}
