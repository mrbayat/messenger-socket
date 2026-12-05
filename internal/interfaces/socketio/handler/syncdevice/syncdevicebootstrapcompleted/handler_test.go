package syncdevicebootstrapcompleted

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
	validSession = "018f1234-5678-7890-abcd-ef1234567890"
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
	calls []devicesync.CompleteBootstrapRequest
	resp  devicesync.CompleteBootstrapResponse
	err   error
}

func (f *fakeDeviceSync) CompleteBootstrap(_ context.Context, req devicesync.CompleteBootstrapRequest) (devicesync.CompleteBootstrapResponse, error) {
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

func payloadArgs(sessionID string) []any {
	return []any{map[string]any{"sessionId": sessionID}}
}

func syncErrorJSON(code string) string {
	return fmt.Sprintf(`{"event":"sync:error","status":"error","data":{"code":%q}}`, code)
}

func cancelledJSON(sessionID string) string {
	return fmt.Sprintf(`{"event":"sync:device:bootstrap:cancelled","status":"success","data":{"sessionId":%q}}`, sessionID)
}

func TestHandle_SuccessEmitsNothing(t *testing.T) {
	cases := map[string]bool{"fresh complete": false, "already completed": true}
	for name, already := range cases {
		t.Run(name, func(t *testing.T) {
			f := newFixture(socketsession.RoleUserWeb, &fakeDeviceSync{
				resp: devicesync.CompleteBootstrapResponse{AlreadyCompleted: already},
			})

			require.NoError(t, f.handler.handle(context.Background(), testSocketID, payloadArgs(validSession)))

			require.Len(t, f.svc.calls, 1)
			assert.Empty(t, f.dispatch.emissions)
		})
	}
}

func TestHandle_RequestUsesSessionIdentityAndRawSessionID(t *testing.T) {
	f := newFixture(socketsession.RoleUserWeb, &fakeDeviceSync{})

	require.NoError(t, f.handler.handle(context.Background(), testSocketID, payloadArgs(" "+validSession+" ")))

	assert.Equal(t, []devicesync.CompleteBootstrapRequest{{
		SessionID:      " " + validSession + " ",
		CallerUserID:   testUserID,
		CallerDeviceID: testDeviceID,
		IsMobile:       false,
	}}, f.svc.calls)
}

func TestHandle_UndecodablePayloadEmitsInvalidPayload(t *testing.T) {
	cases := map[string][]any{
		"no args":     {},
		"nil arg":     {nil},
		"broken json": {`{"sessionId":`},
	}
	for name, args := range cases {
		t.Run(name, func(t *testing.T) {
			f := newFixture(socketsession.RoleUserWeb, &fakeDeviceSync{})

			require.NoError(t, f.handler.handle(context.Background(), testSocketID, args))

			assert.Empty(t, f.svc.calls)
			require.Len(t, f.dispatch.emissions, 1)
			assert.JSONEq(t, syncErrorJSON("INVALID_PAYLOAD"), f.dispatch.emissions[0].json)
		})
	}
}

func TestHandle_InvalidUUIDCancelsToSocketWithoutRPC(t *testing.T) {
	f := newFixture(socketsession.RoleUserWeb, &fakeDeviceSync{})

	require.NoError(t, f.handler.handle(context.Background(), testSocketID, payloadArgs("not-a-uuid")))

	assert.Empty(t, f.svc.calls)
	require.Len(t, f.dispatch.emissions, 1)
	assert.Equal(t, testSocketID, f.dispatch.emissions[0].socketID)
	assert.JSONEq(t, cancelledJSON("not-a-uuid"), f.dispatch.emissions[0].json)
}

func TestHandle_AdminIsRejectedBeforeRPC(t *testing.T) {
	f := newFixture(socketsession.RoleUserMobile, &fakeDeviceSync{})

	require.NoError(t, f.handler.handle(context.Background(), testSocketID, payloadArgs(validSession)))

	assert.Empty(t, f.svc.calls)
	require.Len(t, f.dispatch.emissions, 1)
	assert.JSONEq(t, syncErrorJSON("ADMIN_NOT_ALLOWED"), f.dispatch.emissions[0].json)
}

func TestHandle_ServiceClientRejectionsCancelAndReturnNil(t *testing.T) {
	cases := map[string]error{
		"session not found":  devicesync.ErrSessionNotFound,
		"session mismatch":   devicesync.ErrSessionMismatch,
		"not in progress":    devicesync.ErrSessionNotInProgress,
		"validation":         &devicesync.ValidationError{},
		"wrapped validation": fmt.Errorf("%w: %w", &devicesync.ValidationError{}, port.ErrGRPCInvalidArgument),
		"wrapped sentinel":   fmt.Errorf("%w: %w", devicesync.ErrSessionNotFound, port.ErrGRPCNotFound),
	}
	for name, cause := range cases {
		t.Run(name, func(t *testing.T) {
			f := newFixture(socketsession.RoleUserWeb, &fakeDeviceSync{err: cause})

			require.NoError(t, f.handler.handle(context.Background(), testSocketID, payloadArgs(validSession)))

			require.Len(t, f.dispatch.emissions, 1)
			assert.Equal(t, testSocketID, f.dispatch.emissions[0].socketID)
			assert.JSONEq(t, cancelledJSON(validSession), f.dispatch.emissions[0].json)
		})
	}
}

func TestHandle_ServiceAdminNotAllowed(t *testing.T) {
	f := newFixture(socketsession.RoleUserWeb, &fakeDeviceSync{err: devicesync.ErrAdminNotAllowed})

	require.NoError(t, f.handler.handle(context.Background(), testSocketID, payloadArgs(validSession)))

	require.Len(t, f.dispatch.emissions, 1)
	assert.JSONEq(t, syncErrorJSON("ADMIN_NOT_ALLOWED"), f.dispatch.emissions[0].json)
}

func TestHandle_InfrastructureErrorsCancelAndPropagate(t *testing.T) {
	cases := map[string]error{
		"unavailable": port.ErrGRPCUnavailable,
		"timeout":     port.ErrGRPCTimeout,
		"internal":    port.ErrGRPCInternal,
		"plain":       errors.New("boom"),
	}
	for name, cause := range cases {
		t.Run(name, func(t *testing.T) {
			f := newFixture(socketsession.RoleUserWeb, &fakeDeviceSync{err: cause})

			err := f.handler.handle(context.Background(), testSocketID, payloadArgs(validSession))

			require.Error(t, err)
			assert.ErrorIs(t, err, cause)
			require.Len(t, f.dispatch.emissions, 1)
			assert.JSONEq(t, cancelledJSON(validSession), f.dispatch.emissions[0].json)
		})
	}
}

func TestHandle_MissingSessionIsSilent(t *testing.T) {
	d := &fakeDispatcher{}
	svc := &fakeDeviceSync{}
	h := NewHandler(svc, d, nil, fakeSessions{})

	require.NoError(t, h.handle(context.Background(), testSocketID, payloadArgs(validSession)))

	assert.Empty(t, svc.calls)
	assert.Empty(t, d.emissions)
}

func TestHandle_EmitFailureIsSwallowedOnClientFault(t *testing.T) {
	f := newFixture(socketsession.RoleUserMobile, &fakeDeviceSync{})
	f.dispatch.emitLocalErr = errors.New("socket gone")

	require.NoError(t, f.handler.handle(context.Background(), testSocketID, payloadArgs(validSession)))
}

func TestEvent(t *testing.T) {
	assert.Equal(t, "sync:device:bootstrap:completed", Handler{}.Event())
}
