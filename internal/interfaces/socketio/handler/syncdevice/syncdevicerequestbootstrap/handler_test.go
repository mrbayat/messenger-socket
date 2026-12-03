package syncdevicerequestbootstrap

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"socket-gateway-service/internal/application/port"
	"socket-gateway-service/internal/application/socketsession"
	"socket-gateway-service/internal/domain/devicesync"
	"socket-gateway-service/internal/domain/routing"
)

const (
	testSocketID = "sock-1"
	testUserID   = "01890a5d-ac96-774b-bcce-b302099a8057"
	testDeviceID = "01890a5d-ac96-774b-bcce-b302099a8058"
	testPrimary  = "01890a5d-ac96-774b-bcce-b302099a8059"
	testSession  = "01890a5d-ac96-774b-bcce-b302099a805a"
)

type emission struct {
	kind     string
	socketID string
	userID   string
	json     string
}

type fakeDispatcher struct {
	emissions    []emission
	emitLocalErr error
	routeUserErr error
}

func (f *fakeDispatcher) record(kind, socketID, userID string, payload any) {
	raw, err := json.Marshal(payload)
	if err != nil {
		panic(err)
	}
	f.emissions = append(f.emissions, emission{kind: kind, socketID: socketID, userID: userID, json: string(raw)})
}

func (f *fakeDispatcher) EmitLocal(_ context.Context, socketID string, payload any) error {
	f.record("EmitLocal", socketID, "", payload)
	return f.emitLocalErr
}

func (f *fakeDispatcher) RouteToUser(_ context.Context, userID string, payload any) error {
	f.record("RouteToUser", "", userID, payload)
	return f.routeUserErr
}

func (f *fakeDispatcher) RouteToUsers(context.Context, []string, any) error { return nil }

func (f *fakeDispatcher) RouteToDevice(context.Context, string, string, any) error { return nil }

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
	calls []devicesync.RequestBootstrapRequest
	resp  devicesync.RequestBootstrapResponse
	err   error
}

func (f *fakeDeviceSync) RequestBootstrap(_ context.Context, req devicesync.RequestBootstrapRequest) (devicesync.RequestBootstrapResponse, error) {
	f.calls = append(f.calls, req)
	return f.resp, f.err
}

type fixture struct {
	handler  *Handler
	dispatch *fakeDispatcher
	svc      *fakeDeviceSync
}

func newFixture(role string, svc *fakeDeviceSync) fixture {
	d := &fakeDispatcher{}
	sessions := fakeSessions{
		data:  socketsession.UserSessionData{UserID: testUserID, DeviceID: testDeviceID, Role: role},
		found: true,
	}
	return fixture{
		handler:  NewHandler(svc, d, nil, sessions, ScopeLastMessageCount(20), BootstrapTimeout(300)),
		dispatch: d,
		svc:      svc,
	}
}

func serviceSession(status string) devicesync.Session {
	return devicesync.Session{
		SessionID:       testSession,
		DeviceID:        testDeviceID,
		UserID:          testUserID,
		PrimaryDeviceID: testPrimary,
		Status:          status,
		PrimaryStatus:   "online",
		NextBatchIndex:  1,
	}
}

func successResponse(status string) devicesync.RequestBootstrapResponse {
	return devicesync.RequestBootstrapResponse{
		Session:                 serviceSession(status),
		BootstrapTimeoutSeconds: 999,
		Scope:                   devicesync.Scope{Mode: "service_mode", LastMessageCount: 999},
		TimestampMs:             1,
	}
}

func startedJSON(status string) string {
	return fmt.Sprintf(
		`{"event":"sync:device:bootstrap:started","status":"success","data":{"sessionId":%q,"status":%q,"primaryDeviceId":%q,"primaryStatus":"online","nextBatchIndex":1,"bootstrapTimeout":300}}`,
		testSession, status, testPrimary)
}

func syncErrorJSON(code string) string {
	return fmt.Sprintf(`{"event":"sync:error","status":"error","data":{"code":%q}}`, code)
}

func TestHandle_SuccessEmitsRequestedThenStartedUsingGatewayConfig(t *testing.T) {
	f := newFixture(socketsession.RoleUserWeb, &fakeDeviceSync{resp: successResponse("pending")})

	before := time.Now().UnixMilli()
	require.NoError(t, f.handler.handle(context.Background(), testSocketID, nil))
	after := time.Now().UnixMilli()

	require.Len(t, f.dispatch.emissions, 2)
	requested, started := f.dispatch.emissions[0], f.dispatch.emissions[1]

	assert.Equal(t, "RouteToUser", requested.kind)
	assert.Equal(t, testUserID, requested.userID)
	var envelope struct {
		Event  string `json:"event"`
		Status string `json:"status"`
		Data   struct {
			SessionID      string `json:"sessionId"`
			TargetDeviceID string `json:"targetDeviceId"`
			Status         string `json:"status"`
			NextBatchIndex int    `json:"nextBatchIndex"`
			Timestamp      int64  `json:"timestamp"`
			Scope          struct {
				Mode             string `json:"mode"`
				LastMessageCount int    `json:"lastMessageCount"`
			} `json:"scope"`
		} `json:"data"`
	}
	require.NoError(t, json.Unmarshal([]byte(requested.json), &envelope))
	assert.Equal(t, "sync:device:bootstrap:requested", envelope.Event)
	assert.Equal(t, "success", envelope.Status)
	assert.Equal(t, testSession, envelope.Data.SessionID)
	assert.Equal(t, testDeviceID, envelope.Data.TargetDeviceID)
	assert.Equal(t, "pending", envelope.Data.Status)
	assert.Equal(t, 1, envelope.Data.NextBatchIndex)
	assert.Equal(t, "recent_per_chat", envelope.Data.Scope.Mode)
	assert.Equal(t, 20, envelope.Data.Scope.LastMessageCount)
	assert.GreaterOrEqual(t, envelope.Data.Timestamp, before)
	assert.LessOrEqual(t, envelope.Data.Timestamp, after)

	assert.Equal(t, "EmitLocal", started.kind)
	assert.Equal(t, testSocketID, started.socketID)
	assert.JSONEq(t, startedJSON("pending"), started.json)
}

func TestHandle_ReuseInProgressStillNotifiesAndStarts(t *testing.T) {
	f := newFixture(socketsession.RoleUserWeb, &fakeDeviceSync{resp: successResponse("in_progress")})

	require.NoError(t, f.handler.handle(context.Background(), testSocketID, nil))

	require.Len(t, f.dispatch.emissions, 2)
	assert.Equal(t, "RouteToUser", f.dispatch.emissions[0].kind)
	assert.Contains(t, f.dispatch.emissions[0].json, `"status":"in_progress"`)
	assert.JSONEq(t, startedJSON("in_progress"), f.dispatch.emissions[1].json)
}

func TestHandle_RequestCarriesAuthenticatedIdentityAsNonMobile(t *testing.T) {
	f := newFixture(socketsession.RoleUserWeb, &fakeDeviceSync{resp: successResponse("pending")})

	require.NoError(t, f.handler.handle(context.Background(), testSocketID, []any{`{"userId":"evil","deviceId":"evil"}`}))

	assert.Equal(t, []devicesync.RequestBootstrapRequest{
		{UserID: testUserID, DeviceID: testDeviceID, IsMobile: false},
	}, f.svc.calls)
}

func TestHandle_AdminIsRejectedBeforeAnyRPC(t *testing.T) {
	f := newFixture(socketsession.RoleUserMobile, &fakeDeviceSync{})

	require.NoError(t, f.handler.handle(context.Background(), testSocketID, nil))

	assert.Empty(t, f.svc.calls)
	require.Len(t, f.dispatch.emissions, 1)
	assert.Equal(t, "EmitLocal", f.dispatch.emissions[0].kind)
	assert.Equal(t, testSocketID, f.dispatch.emissions[0].socketID)
	assert.JSONEq(t, syncErrorJSON("ADMIN_NOT_ALLOWED"), f.dispatch.emissions[0].json)
}

func TestHandle_ServiceClientFaultsEmitSyncErrorOnly(t *testing.T) {
	cases := map[string]struct {
		err  error
		code string
	}{
		"bootstrap not allowed":         {devicesync.ErrBootstrapNotAllowed, "BOOTSTRAP_NOT_ALLOWED"},
		"admin not allowed":             {devicesync.ErrAdminNotAllowed, "ADMIN_NOT_ALLOWED"},
		"primary device offline":        {devicesync.ErrPrimaryDeviceOffline, "PRIMARY_DEVICE_OFFLINE"},
		"wrapped with generic sentinel": {fmt.Errorf("%w: %w", devicesync.ErrPrimaryDeviceOffline, port.ErrGRPCFailedPrecondition), "PRIMARY_DEVICE_OFFLINE"},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			f := newFixture(socketsession.RoleUserWeb, &fakeDeviceSync{err: tc.err})

			require.NoError(t, f.handler.handle(context.Background(), testSocketID, nil))

			require.Len(t, f.dispatch.emissions, 1)
			assert.Equal(t, "EmitLocal", f.dispatch.emissions[0].kind)
			assert.Equal(t, testSocketID, f.dispatch.emissions[0].socketID)
			assert.JSONEq(t, syncErrorJSON(tc.code), f.dispatch.emissions[0].json)
		})
	}
}

func TestHandle_UnexpectedErrorsPropagateWithoutEmitting(t *testing.T) {
	cases := map[string]error{
		"infrastructure": port.ErrGRPCUnavailable,
		"timeout":        port.ErrGRPCTimeout,
		"internal":       port.ErrGRPCInternal,
		"validation":     fmt.Errorf("%w: %w", &devicesync.ValidationError{}, port.ErrGRPCInvalidArgument),
		"other reason":   devicesync.ErrSessionNotFound,
		"plain":          errors.New("boom"),
	}
	for name, cause := range cases {
		t.Run(name, func(t *testing.T) {
			f := newFixture(socketsession.RoleUserWeb, &fakeDeviceSync{err: cause})

			err := f.handler.handle(context.Background(), testSocketID, nil)

			require.Error(t, err)
			assert.ErrorIs(t, err, cause)
			assert.Empty(t, f.dispatch.emissions)
		})
	}
}

func TestHandle_MissingSessionIsSilent(t *testing.T) {
	d := &fakeDispatcher{}
	svc := &fakeDeviceSync{}
	h := NewHandler(svc, d, nil, fakeSessions{}, ScopeLastMessageCount(20), BootstrapTimeout(300))

	require.NoError(t, h.handle(context.Background(), testSocketID, nil))

	assert.Empty(t, svc.calls)
	assert.Empty(t, d.emissions)
}

func TestHandle_NotifyFailureDoesNotAffectStarted(t *testing.T) {
	f := newFixture(socketsession.RoleUserWeb, &fakeDeviceSync{resp: successResponse("pending")})
	f.dispatch.routeUserErr = errors.New("route down")

	require.NoError(t, f.handler.handle(context.Background(), testSocketID, nil))

	require.Len(t, f.dispatch.emissions, 2)
	assert.JSONEq(t, startedJSON("pending"), f.dispatch.emissions[1].json)
}

func TestHandle_EmitLocalFailureIsSwallowed(t *testing.T) {
	f := newFixture(socketsession.RoleUserWeb, &fakeDeviceSync{resp: successResponse("pending")})
	f.dispatch.emitLocalErr = errors.New("socket gone")

	require.NoError(t, f.handler.handle(context.Background(), testSocketID, nil))
	assert.Len(t, f.dispatch.emissions, 2)

	admin := newFixture(socketsession.RoleUserMobile, &fakeDeviceSync{})
	admin.dispatch.emitLocalErr = errors.New("socket gone")
	require.NoError(t, admin.handler.handle(context.Background(), testSocketID, nil))
}

func TestEvent(t *testing.T) {
	assert.Equal(t, "sync:device:request_bootstrap", Handler{}.Event())
}
