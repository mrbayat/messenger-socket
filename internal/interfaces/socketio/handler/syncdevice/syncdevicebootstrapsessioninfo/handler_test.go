package syncdevicebootstrapsessioninfo

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"testing"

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
	testTarget   = "01890a5d-ac96-774b-bcce-b302099a8059"
	testSession  = "01890a5d-ac96-774b-bcce-b302099a805a"

	invalidCode1 = "INVALID_PAYLOAD syncdevicebootstrapsessioninfo 1"
	invalidCode2 = "INVALID_PAYLOAD syncdevicebootstrapsessioninfo 2"
)

type emission struct {
	kind     string
	socketID string
	json     string
}

type fakeDispatcher struct {
	emissions    []emission
	emitLocalErr error
}

func (f *fakeDispatcher) EmitLocal(_ context.Context, socketID string, payload any) error {
	raw, err := json.Marshal(payload)
	if err != nil {
		panic(err)
	}
	f.emissions = append(f.emissions, emission{kind: "EmitLocal", socketID: socketID, json: string(raw)})
	return f.emitLocalErr
}

func (f *fakeDispatcher) RouteToUser(context.Context, string, any) error { return nil }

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
	calls []devicesync.GetSessionInfoRequest
	resp  devicesync.GetSessionInfoResponse
	err   error
}

func (f *fakeDeviceSync) GetSessionInfo(_ context.Context, req devicesync.GetSessionInfoRequest) (devicesync.GetSessionInfoResponse, error) {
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
	return fixture{handler: NewHandler(svc, d, nil, sessions), dispatch: d, svc: svc}
}

func payloadFor(deviceID string) []any {
	return []any{map[string]any{"deviceId": deviceID}}
}

func syncErrorJSON(code string) string {
	return fmt.Sprintf(`{"event":"sync:error","status":"error","data":{"code":%q}}`, code)
}

func infoJSON(targetDeviceID, status string, nextBatch, totalBatches, batchSize int) string {
	return fmt.Sprintf(
		`{"event":"sync:device:bootstrap:session:info","status":"success","data":{"sessionId":%q,"primaryDeviceId":"primary","nextBatchIndex":%d,"totalBatches":%d,"chatsBatchSize":%d,"targetDeviceId":%q,"status":%q}}`,
		testSession, nextBatch, totalBatches, batchSize, targetDeviceID, status)
}

func TestHandle_SuccessMapsAllFields(t *testing.T) {
	f := newFixture(socketsession.RoleUserWeb, &fakeDeviceSync{resp: devicesync.GetSessionInfoResponse{
		Session: devicesync.Session{
			SessionID: testSession, PrimaryDeviceID: "primary", Status: "in_progress",
			NextBatchIndex: 3, TotalBatches: 7, ChatsBatchSize: 10,
		},
	}})

	require.NoError(t, f.handler.handle(context.Background(), testSocketID, payloadFor(testTarget)))

	require.Len(t, f.dispatch.emissions, 1)
	assert.Equal(t, testSocketID, f.dispatch.emissions[0].socketID)
	assert.JSONEq(t, infoJSON(testTarget, "in_progress", 3, 7, 10), f.dispatch.emissions[0].json)
}

func TestHandle_PreAcceptReportsZeroBatchTotals(t *testing.T) {
	f := newFixture(socketsession.RoleUserWeb, &fakeDeviceSync{resp: devicesync.GetSessionInfoResponse{
		Session: devicesync.Session{
			SessionID: testSession, PrimaryDeviceID: "primary", Status: "pending",
		},
	}})

	require.NoError(t, f.handler.handle(context.Background(), testSocketID, payloadFor(testTarget)))

	require.Len(t, f.dispatch.emissions, 1)
	assert.JSONEq(t, infoJSON(testTarget, "pending", 0, 0, 0), f.dispatch.emissions[0].json)
}

func TestHandle_InvalidPayloadEmitsCode1WithoutRPC(t *testing.T) {
	cases := map[string][]any{
		"no args":        {},
		"nil arg":        {nil},
		"broken json":    {`{"deviceId":`},
		"not v7":         payloadFor("11111111-1111-1111-1111-111111111111"),
		"empty":          payloadFor(""),
		"blank":          payloadFor("   "),
		"missing field":  {map[string]any{"other": "x"}},
		"array payload":  {[]any{1, 2}},
		"number payload": {42},
	}
	for name, args := range cases {
		t.Run(name, func(t *testing.T) {
			f := newFixture(socketsession.RoleUserWeb, &fakeDeviceSync{})

			require.NoError(t, f.handler.handle(context.Background(), testSocketID, args))

			assert.Empty(t, f.svc.calls)
			require.Len(t, f.dispatch.emissions, 1)
			assert.Equal(t, testSocketID, f.dispatch.emissions[0].socketID)
			assert.JSONEq(t, syncErrorJSON(invalidCode1), f.dispatch.emissions[0].json)
		})
	}
}

func TestHandle_ServiceClientFaultsEmitCode2(t *testing.T) {
	cases := map[string]error{
		"session not found": devicesync.ErrSessionNotFound,
		"wrapped not found": fmt.Errorf("%w: %w", devicesync.ErrSessionNotFound, port.ErrGRPCNotFound),
		"validation":        fmt.Errorf("%w: %w", &devicesync.ValidationError{}, port.ErrGRPCInvalidArgument),
	}
	for name, cause := range cases {
		t.Run(name, func(t *testing.T) {
			f := newFixture(socketsession.RoleUserWeb, &fakeDeviceSync{err: cause})

			require.NoError(t, f.handler.handle(context.Background(), testSocketID, payloadFor(testTarget)))

			require.Len(t, f.dispatch.emissions, 1)
			assert.Equal(t, testSocketID, f.dispatch.emissions[0].socketID)
			assert.JSONEq(t, syncErrorJSON(invalidCode2), f.dispatch.emissions[0].json)
		})
	}
}

func TestHandle_UntrimmedDeviceIDIsForwardedAndEchoed(t *testing.T) {
	padded := "  " + testTarget + "  "
	f := newFixture(socketsession.RoleUserWeb, &fakeDeviceSync{resp: devicesync.GetSessionInfoResponse{
		Session: devicesync.Session{SessionID: testSession, PrimaryDeviceID: "primary", Status: "pending"},
	}})

	require.NoError(t, f.handler.handle(context.Background(), testSocketID, payloadFor(padded)))

	require.Len(t, f.svc.calls, 1)
	assert.Equal(t, padded, f.svc.calls[0].DeviceID)
	require.Len(t, f.dispatch.emissions, 1)
	assert.JSONEq(t, infoJSON(padded, "pending", 0, 0, 0), f.dispatch.emissions[0].json)
}

func TestHandle_PaddedDeviceIDRejectedByServiceYieldsCode2(t *testing.T) {
	f := newFixture(socketsession.RoleUserWeb, &fakeDeviceSync{
		err: fmt.Errorf("%w: %w", &devicesync.ValidationError{}, port.ErrGRPCInvalidArgument),
	})

	require.NoError(t, f.handler.handle(context.Background(), testSocketID, payloadFor(" "+testTarget)))

	require.Len(t, f.dispatch.emissions, 1)
	assert.JSONEq(t, syncErrorJSON(invalidCode2), f.dispatch.emissions[0].json)
}

func TestHandle_UnexpectedErrorsPropagateWithoutEmitting(t *testing.T) {
	cases := map[string]error{
		"unavailable": port.ErrGRPCUnavailable,
		"timeout":     port.ErrGRPCTimeout,
		"internal":    port.ErrGRPCInternal,
		"permission":  devicesync.ErrNotPrimaryDevice,
		"plain":       errors.New("boom"),
	}
	for name, cause := range cases {
		t.Run(name, func(t *testing.T) {
			f := newFixture(socketsession.RoleUserWeb, &fakeDeviceSync{err: cause})

			err := f.handler.handle(context.Background(), testSocketID, payloadFor(testTarget))

			require.Error(t, err)
			assert.ErrorIs(t, err, cause)
			assert.Empty(t, f.dispatch.emissions)
		})
	}
}

func TestHandle_IdentityAndRoleAreForwardedFromSession(t *testing.T) {
	cases := map[string]struct {
		role     string
		isMobile bool
	}{
		"admin":     {socketsession.RoleUserMobile, true},
		"non-admin": {socketsession.RoleUserWeb, false},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			f := newFixture(tc.role, &fakeDeviceSync{})

			require.NoError(t, f.handler.handle(context.Background(), testSocketID, payloadFor(testTarget)))

			assert.Equal(t, []devicesync.GetSessionInfoRequest{{
				DeviceID:       testTarget,
				CallerUserID:   testUserID,
				CallerDeviceID: testDeviceID,
				IsMobile:       tc.isMobile,
			}}, f.svc.calls)
		})
	}
}

func TestHandle_MissingSessionIsSilent(t *testing.T) {
	d := &fakeDispatcher{}
	svc := &fakeDeviceSync{}
	h := NewHandler(svc, d, nil, fakeSessions{})

	require.NoError(t, h.handle(context.Background(), testSocketID, payloadFor(testTarget)))

	assert.Empty(t, svc.calls)
	assert.Empty(t, d.emissions)
}

func TestHandle_EmitFailureIsSwallowed(t *testing.T) {
	f := newFixture(socketsession.RoleUserWeb, &fakeDeviceSync{})
	f.dispatch.emitLocalErr = errors.New("socket gone")

	require.NoError(t, f.handler.handle(context.Background(), testSocketID, payloadFor(testTarget)))
	require.NoError(t, f.handler.handle(context.Background(), testSocketID, nil))
}

func TestEvent(t *testing.T) {
	assert.Equal(t, "sync:device:bootstrap:session:info", Handler{}.Event())
}
