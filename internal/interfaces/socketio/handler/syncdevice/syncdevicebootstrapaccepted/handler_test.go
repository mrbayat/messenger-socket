package syncdevicebootstrapaccepted

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"socket-gateway-service/internal/application/port"
	"socket-gateway-service/internal/application/socketsession"
	"socket-gateway-service/internal/domain/devicesync"
	"socket-gateway-service/internal/domain/routing"
	syncdevicerequestbootstrap "socket-gateway-service/internal/interfaces/socketio/handler/syncdevice/syncdevicerequestbootstrap"
)

const (
	testSocketID = "sock-1"
	testUserID   = "01890a5d-ac96-774b-bcce-b302099a8057"
	testPrimary  = "01890a5d-ac96-774b-bcce-b302099a8059"
	testWeb      = "01890a5d-ac96-774b-bcce-b302099a8058"
)

type emission struct {
	kind     string
	socketID string
	userID   string
	deviceID string
	json     string
}

type fakeDispatcher struct {
	emissions      []emission
	emitLocalErr   error
	routeDeviceErr error
}

func (f *fakeDispatcher) record(e emission, payload any) {
	raw, err := json.Marshal(payload)
	if err != nil {
		panic(err)
	}
	e.json = string(raw)
	f.emissions = append(f.emissions, e)
}

func (f *fakeDispatcher) EmitLocal(_ context.Context, socketID string, payload any) error {
	f.record(emission{kind: "EmitLocal", socketID: socketID}, payload)
	return f.emitLocalErr
}

func (f *fakeDispatcher) RouteToUser(context.Context, string, any) error { return nil }

func (f *fakeDispatcher) RouteToUsers(context.Context, []string, any) error { return nil }

func (f *fakeDispatcher) RouteToDevice(_ context.Context, userID, deviceID string, payload any) error {
	f.record(emission{kind: "RouteToDevice", userID: userID, deviceID: deviceID}, payload)
	return f.routeDeviceErr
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

type fakeDeviceSync struct {
	port.DeviceSyncClient
	calls []devicesync.AcceptBootstrapRequest
	resp  devicesync.AcceptBootstrapResponse
	err   error
}

func (f *fakeDeviceSync) AcceptBootstrap(_ context.Context, req devicesync.AcceptBootstrapRequest) (devicesync.AcceptBootstrapResponse, error) {
	f.calls = append(f.calls, req)
	return f.resp, f.err
}

type fixture struct {
	handler  *Handler
	dispatch *fakeDispatcher
	svc      *fakeDeviceSync
}

func newFixture(svc *fakeDeviceSync, sessionFound bool) fixture {
	d := &fakeDispatcher{}
	sessions := fakeSessions{
		data:  socketsession.UserSessionData{UserID: testUserID, DeviceID: testPrimary, Role: socketsession.RoleUserMobile},
		found: sessionFound,
	}
	h := NewHandler(svc, d, nil, sessions,
		syncdevicerequestbootstrap.ScopeLastMessageCount(20),
		EstimatedSecondsPerBatch(1.5), EstimatedDurationMax(10))
	return fixture{handler: h, dispatch: d, svc: svc}
}

func serviceResponse(totalBatches, batchSize int32) devicesync.AcceptBootstrapResponse {
	return devicesync.AcceptBootstrapResponse{
		Session: devicesync.Session{
			SessionID: validSessionID, DeviceID: testWeb, UserID: testUserID, PrimaryDeviceID: testPrimary,
			Status: "in_progress", NextBatchIndex: 1, TotalBatches: totalBatches, ChatsBatchSize: batchSize,
		},
		Scope:                    devicesync.Scope{Mode: "service_mode", LastMessageCount: 999},
		EstimatedDurationSeconds: 999,
	}
}

func payloadArgs(sessionID, target string, chats any) []any {
	m := map[string]any{"sessionId": sessionID, "targetDeviceId": target}
	if chats != nil {
		m["chatsCount"] = chats
	}
	return []any{m}
}

func cancelledJSON(sessionID string) string {
	return fmt.Sprintf(`{"event":"sync:device:bootstrap:cancelled","status":"success","data":{"sessionId":%q}}`, sessionID)
}

func startTransferJSON(totalBatches, batchSize int) string {
	return fmt.Sprintf(
		`{"event":"sync:device:bootstrap:start_transfer","status":"success","data":{"sessionId":%q,"targetDeviceId":%q,"status":"in_progress","nextBatchIndex":1,"totalBatches":%d,"chatsBatchSize":%d,"scope":{"mode":"recent_per_chat","lastMessageCount":20}}}`,
		validSessionID, testWeb, totalBatches, batchSize)
}

func acceptedJSON(totalBatches int, estimated string) string {
	return fmt.Sprintf(
		`{"event":"sync:device:bootstrap:accepted","status":"success","data":{"sessionId":%q,"primaryDeviceId":%q,"nextBatchIndex":1,"totalBatches":%d,"estimatedDuration":%s}}`,
		validSessionID, testPrimary, totalBatches, estimated)
}

func TestHandle_SuccessEmitsStartTransferThenAcceptedUsingGatewayConfig(t *testing.T) {
	f := newFixture(&fakeDeviceSync{resp: serviceResponse(4, 10)}, true)

	require.NoError(t, f.handler.handle(context.Background(), testSocketID, payloadArgs(validSessionID, testWeb, 37)))

	require.Len(t, f.dispatch.emissions, 2)
	start, accepted := f.dispatch.emissions[0], f.dispatch.emissions[1]
	assert.Equal(t, "EmitLocal", start.kind)
	assert.Equal(t, testSocketID, start.socketID)
	assert.JSONEq(t, startTransferJSON(4, 10), start.json)
	assert.Equal(t, "RouteToDevice", accepted.kind)
	assert.Equal(t, testUserID, accepted.userID)
	assert.Equal(t, testWeb, accepted.deviceID)
	assert.JSONEq(t, acceptedJSON(4, "6"), accepted.json)
}

func TestHandle_EstimatedDurationIsCappedByGatewayMax(t *testing.T) {
	f := newFixture(&fakeDeviceSync{resp: serviceResponse(10, 10)}, true)

	require.NoError(t, f.handler.handle(context.Background(), testSocketID, payloadArgs(validSessionID, testWeb, 100)))

	require.Len(t, f.dispatch.emissions, 2)
	assert.JSONEq(t, acceptedJSON(10, "10"), f.dispatch.emissions[1].json)
}

func TestHandle_ZeroChatsIsValidAndYieldsZeroTotals(t *testing.T) {
	f := newFixture(&fakeDeviceSync{resp: serviceResponse(0, 10)}, true)

	require.NoError(t, f.handler.handle(context.Background(), testSocketID, payloadArgs(validSessionID, testWeb, 0)))

	require.Len(t, f.svc.calls, 1)
	assert.EqualValues(t, 0, f.svc.calls[0].ChatsCount)
	require.Len(t, f.dispatch.emissions, 2)
	assert.JSONEq(t, startTransferJSON(0, 10), f.dispatch.emissions[0].json)
	assert.JSONEq(t, acceptedJSON(0, "0"), f.dispatch.emissions[1].json)
}

func TestHandle_RequestUsesSessionIdentityAndRawPayloadValues(t *testing.T) {
	f := newFixture(&fakeDeviceSync{resp: serviceResponse(1, 10)}, true)

	require.NoError(t, f.handler.handle(context.Background(), testSocketID, payloadArgs(validSessionID, " "+testWeb+" ", 5)))

	assert.Equal(t, []devicesync.AcceptBootstrapRequest{{
		SessionID:      validSessionID,
		TargetDeviceID: " " + testWeb + " ",
		CallerDeviceID: testPrimary,
		ChatsCount:     5,
	}}, f.svc.calls)
}

func TestHandle_UndecodablePayloadIsSilent(t *testing.T) {
	cases := map[string][]any{
		"no args":     {},
		"nil arg":     {nil},
		"broken json": {`{"sessionId":`},
		"float count": {`{"sessionId":"x","targetDeviceId":"y","chatsCount":1.5}`},
	}
	for name, args := range cases {
		t.Run(name, func(t *testing.T) {
			f := newFixture(&fakeDeviceSync{}, true)

			require.NoError(t, f.handler.handle(context.Background(), testSocketID, args))

			assert.Empty(t, f.svc.calls)
			assert.Empty(t, f.dispatch.emissions)
		})
	}
}

func TestHandle_InvalidPayloadCancelsToSocketOnlyWithoutRPC(t *testing.T) {
	cases := map[string][]any{
		"session id not v7":      payloadArgs("11111111-1111-1111-1111-111111111111", testWeb, 1),
		"empty target":           payloadArgs(validSessionID, "", 1),
		"blank target":           payloadArgs(validSessionID, "   ", 1),
		"missing chats count":    payloadArgs(validSessionID, testWeb, nil),
		"negative chats count":   payloadArgs(validSessionID, testWeb, -1),
		"chats count over int32": payloadArgs(validSessionID, testWeb, int64(math.MaxInt32)+1),
	}
	for name, args := range cases {
		t.Run(name, func(t *testing.T) {
			f := newFixture(&fakeDeviceSync{}, true)
			raw := args[0].(map[string]any)["sessionId"].(string)

			require.NoError(t, f.handler.handle(context.Background(), testSocketID, args))

			assert.Empty(t, f.svc.calls)
			require.Len(t, f.dispatch.emissions, 1)
			assert.Equal(t, "EmitLocal", f.dispatch.emissions[0].kind)
			assert.Equal(t, testSocketID, f.dispatch.emissions[0].socketID)
			assert.JSONEq(t, cancelledJSON(raw), f.dispatch.emissions[0].json)
		})
	}
}

func TestHandle_MaxInt32ChatsCountIsAccepted(t *testing.T) {
	f := newFixture(&fakeDeviceSync{resp: serviceResponse(1, 10)}, true)

	require.NoError(t, f.handler.handle(context.Background(), testSocketID, payloadArgs(validSessionID, testWeb, math.MaxInt32)))

	require.Len(t, f.svc.calls, 1)
	assert.EqualValues(t, math.MaxInt32, f.svc.calls[0].ChatsCount)
}

func TestHandle_MissingSessionCancelsToSocketOnly(t *testing.T) {
	f := newFixture(&fakeDeviceSync{}, false)

	require.NoError(t, f.handler.handle(context.Background(), testSocketID, payloadArgs(validSessionID, testWeb, 1)))

	assert.Empty(t, f.svc.calls)
	require.Len(t, f.dispatch.emissions, 1)
	assert.Equal(t, "EmitLocal", f.dispatch.emissions[0].kind)
	assert.JSONEq(t, cancelledJSON(validSessionID), f.dispatch.emissions[0].json)
}

func TestHandle_AnyServiceErrorCancelsToSocketAndWebAndReturnsNil(t *testing.T) {
	cases := map[string]error{
		"session not found":       devicesync.ErrSessionNotFound,
		"session mismatch":        devicesync.ErrSessionMismatch,
		"not primary":             devicesync.ErrNotPrimaryDevice,
		"not in progress":         devicesync.ErrSessionNotInProgress,
		"admin not allowed":       devicesync.ErrAdminNotAllowed,
		"validation":              fmt.Errorf("%w: %w", &devicesync.ValidationError{}, port.ErrGRPCInvalidArgument),
		"infrastructure":          port.ErrGRPCUnavailable,
		"timeout":                 port.ErrGRPCTimeout,
		"internal":                port.ErrGRPCInternal,
		"plain":                   errors.New("boom"),
		"wrapped not-in-progress": fmt.Errorf("%w: %w", devicesync.ErrSessionNotInProgress, port.ErrGRPCFailedPrecondition),
	}
	for name, cause := range cases {
		t.Run(name, func(t *testing.T) {
			f := newFixture(&fakeDeviceSync{err: cause}, true)

			require.NoError(t, f.handler.handle(context.Background(), testSocketID, payloadArgs(validSessionID, testWeb, 3)))

			require.Len(t, f.dispatch.emissions, 2)
			assert.Equal(t, "EmitLocal", f.dispatch.emissions[0].kind)
			assert.Equal(t, testSocketID, f.dispatch.emissions[0].socketID)
			assert.JSONEq(t, cancelledJSON(validSessionID), f.dispatch.emissions[0].json)
			assert.Equal(t, "RouteToDevice", f.dispatch.emissions[1].kind)
			assert.Equal(t, testUserID, f.dispatch.emissions[1].userID)
			assert.Equal(t, testWeb, f.dispatch.emissions[1].deviceID)
			assert.JSONEq(t, cancelledJSON(validSessionID), f.dispatch.emissions[1].json)
		})
	}
}

func TestHandle_EmitFailuresDoNotChangeResult(t *testing.T) {
	f := newFixture(&fakeDeviceSync{resp: serviceResponse(2, 10)}, true)
	f.dispatch.emitLocalErr = errors.New("socket gone")
	f.dispatch.routeDeviceErr = errors.New("route down")

	require.NoError(t, f.handler.handle(context.Background(), testSocketID, payloadArgs(validSessionID, testWeb, 3)))
	assert.Len(t, f.dispatch.emissions, 2)

	failing := newFixture(&fakeDeviceSync{err: devicesync.ErrNotPrimaryDevice}, true)
	failing.dispatch.emitLocalErr = errors.New("socket gone")
	failing.dispatch.routeDeviceErr = errors.New("route down")
	require.NoError(t, failing.handler.handle(context.Background(), testSocketID, payloadArgs(validSessionID, testWeb, 3)))
}

func TestEvent(t *testing.T) {
	assert.Equal(t, "sync:device:bootstrap:accepted", Handler{}.Event())
}
