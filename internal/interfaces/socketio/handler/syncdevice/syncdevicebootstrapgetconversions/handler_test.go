package syncdevicebootstrapgetconversions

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
)

const (
	testSocketID = "sock-1"
	testUserID   = "01890a5d-ac96-774b-bcce-b302099a8057"
	testDeviceID = "01890a5d-ac96-774b-bcce-b302099a8058"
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
	calls []devicesync.GetConversationsRequest
	resp  devicesync.GetConversationsResponse
	err   error
}

func (f *fakeDeviceSync) GetConversations(_ context.Context, req devicesync.GetConversationsRequest) (devicesync.GetConversationsResponse, error) {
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

func payloadArgs(sessionID string, index any) []any {
	m := map[string]any{"sessionId": sessionID}
	if index != nil {
		m["batchIndex"] = index
	}
	return []any{m}
}

func syncErrorJSON(code string) string {
	return fmt.Sprintf(`{"event":"sync:error","status":"error","data":{"code":%q}}`, code)
}

func ackJSON(batchIndex int, conversations, clientState string) string {
	if clientState == "" {
		return fmt.Sprintf(
			`{"event":"sync:device:bootstrap:get:conversions:ack","status":"success","data":{"sessionId":%q,"batchIndex":%d,"conversations":%s}}`,
			validSessionID, batchIndex, conversations)
	}
	return fmt.Sprintf(
		`{"event":"sync:device:bootstrap:get:conversions:ack","status":"success","data":{"sessionId":%q,"batchIndex":%d,"conversations":%s,"clientState":%s}}`,
		validSessionID, batchIndex, conversations, clientState)
}

func TestHandle_SuccessWithConversationsOnly(t *testing.T) {
	f := newFixture(socketsession.RoleUserWeb, &fakeDeviceSync{resp: devicesync.GetConversationsResponse{
		Conversations: []byte(`[{"conversationId":"c1"}]`),
	}})

	require.NoError(t, f.handler.handle(context.Background(), testSocketID, payloadArgs(validSessionID, 1)))

	require.Len(t, f.dispatch.emissions, 1)
	assert.Equal(t, testSocketID, f.dispatch.emissions[0].socketID)
	assert.JSONEq(t, ackJSON(1, `[{"conversationId":"c1"}]`, ""), f.dispatch.emissions[0].json)
}

func TestHandle_SuccessWithClientState(t *testing.T) {
	f := newFixture(socketsession.RoleUserWeb, &fakeDeviceSync{resp: devicesync.GetConversationsResponse{
		Conversations: []byte(`[]`),
		ClientState:   []byte(`{"lockState":"YWJj"}`),
	}})

	require.NoError(t, f.handler.handle(context.Background(), testSocketID, payloadArgs(validSessionID, 1)))

	require.Len(t, f.dispatch.emissions, 1)
	assert.JSONEq(t, ackJSON(1, `[]`, `{"lockState":"YWJj"}`), f.dispatch.emissions[0].json)
}

func TestHandle_EmptyOrNilConversationsBecomeEmptyArray(t *testing.T) {
	cases := map[string][]byte{"nil": nil, "empty": {}}
	for name, conversations := range cases {
		t.Run(name, func(t *testing.T) {
			f := newFixture(socketsession.RoleUserWeb, &fakeDeviceSync{resp: devicesync.GetConversationsResponse{
				Conversations: conversations,
			}})

			require.NoError(t, f.handler.handle(context.Background(), testSocketID, payloadArgs(validSessionID, 2)))

			require.Len(t, f.dispatch.emissions, 1)
			assert.JSONEq(t, ackJSON(2, `[]`, ""), f.dispatch.emissions[0].json)
		})
	}
}

func TestHandle_EmptyClientStateIsOmitted(t *testing.T) {
	f := newFixture(socketsession.RoleUserWeb, &fakeDeviceSync{resp: devicesync.GetConversationsResponse{
		Conversations: []byte(`[]`),
		ClientState:   []byte{},
	}})

	require.NoError(t, f.handler.handle(context.Background(), testSocketID, payloadArgs(validSessionID, 1)))

	require.Len(t, f.dispatch.emissions, 1)
	assert.JSONEq(t, ackJSON(1, `[]`, ""), f.dispatch.emissions[0].json)
}

func TestHandle_RequestUsesSessionIdentityAndRawSessionID(t *testing.T) {
	f := newFixture(socketsession.RoleUserWeb, &fakeDeviceSync{})

	require.NoError(t, f.handler.handle(context.Background(), testSocketID, payloadArgs(" "+validSessionID+" ", 3)))

	assert.Equal(t, []devicesync.GetConversationsRequest{{
		SessionID:      " " + validSessionID + " ",
		CallerUserID:   testUserID,
		CallerDeviceID: testDeviceID,
		BatchIndex:     3,
		IsMobile:       false,
	}}, f.svc.calls)
}

func TestHandle_AdminIsRejectedBeforeRPC(t *testing.T) {
	f := newFixture(socketsession.RoleUserMobile, &fakeDeviceSync{})

	require.NoError(t, f.handler.handle(context.Background(), testSocketID, payloadArgs(validSessionID, 1)))

	assert.Empty(t, f.svc.calls)
	require.Len(t, f.dispatch.emissions, 1)
	assert.JSONEq(t, syncErrorJSON("ADMIN_NOT_ALLOWED"), f.dispatch.emissions[0].json)
}

func TestHandle_UndecodableAndInvalidPayloadEmitInvalidPayload(t *testing.T) {
	cases := map[string][]any{
		"no args":              {},
		"nil arg":              {nil},
		"broken json":          {`{"sessionId":`},
		"session id not v7":    payloadArgs("11111111-1111-1111-1111-111111111111", 1),
		"missing batch index":  payloadArgs(validSessionID, nil),
		"negative batch index": payloadArgs(validSessionID, -1),
		"batch index over i32": payloadArgs(validSessionID, int64(math.MaxInt32)+1),
	}
	for name, args := range cases {
		t.Run(name, func(t *testing.T) {
			f := newFixture(socketsession.RoleUserWeb, &fakeDeviceSync{})

			require.NoError(t, f.handler.handle(context.Background(), testSocketID, args))

			assert.Empty(t, f.svc.calls)
			require.Len(t, f.dispatch.emissions, 1)
			assert.Equal(t, testSocketID, f.dispatch.emissions[0].socketID)
			assert.JSONEq(t, syncErrorJSON("INVALID_PAYLOAD"), f.dispatch.emissions[0].json)
		})
	}
}

func TestHandle_ServiceInvalidPayloadErrors(t *testing.T) {
	cases := map[string]error{
		"session not found":  devicesync.ErrSessionNotFound,
		"session mismatch":   devicesync.ErrSessionMismatch,
		"not in progress":    devicesync.ErrSessionNotInProgress,
		"batch not found":    devicesync.ErrBatchNotFound,
		"validation":         &devicesync.ValidationError{},
		"wrapped validation": fmt.Errorf("%w: %w", &devicesync.ValidationError{}, port.ErrGRPCInvalidArgument),
		"wrapped sentinel":   fmt.Errorf("%w: %w", devicesync.ErrBatchNotFound, port.ErrGRPCNotFound),
	}
	for name, cause := range cases {
		t.Run(name, func(t *testing.T) {
			f := newFixture(socketsession.RoleUserWeb, &fakeDeviceSync{err: cause})

			require.NoError(t, f.handler.handle(context.Background(), testSocketID, payloadArgs(validSessionID, 1)))

			require.Len(t, f.dispatch.emissions, 1)
			assert.JSONEq(t, syncErrorJSON("INVALID_PAYLOAD"), f.dispatch.emissions[0].json)
		})
	}
}

func TestHandle_ZeroBatchIndexPassesShapeCheckAndServiceValidationBecomesInvalidPayload(t *testing.T) {
	f := newFixture(socketsession.RoleUserWeb, &fakeDeviceSync{
		err: fmt.Errorf("%w: %w", &devicesync.ValidationError{}, port.ErrGRPCInvalidArgument),
	})

	require.NoError(t, f.handler.handle(context.Background(), testSocketID, payloadArgs(validSessionID, 0)))

	require.Len(t, f.svc.calls, 1)
	assert.EqualValues(t, 0, f.svc.calls[0].BatchIndex)
	require.Len(t, f.dispatch.emissions, 1)
	assert.JSONEq(t, syncErrorJSON("INVALID_PAYLOAD"), f.dispatch.emissions[0].json)
}

func TestHandle_ServiceAdminNotAllowed(t *testing.T) {
	f := newFixture(socketsession.RoleUserWeb, &fakeDeviceSync{err: devicesync.ErrAdminNotAllowed})

	require.NoError(t, f.handler.handle(context.Background(), testSocketID, payloadArgs(validSessionID, 1)))

	require.Len(t, f.dispatch.emissions, 1)
	assert.JSONEq(t, syncErrorJSON("ADMIN_NOT_ALLOWED"), f.dispatch.emissions[0].json)
}

func TestHandle_InfrastructureErrorsPropagateWithoutEmitting(t *testing.T) {
	cases := map[string]error{
		"unavailable": port.ErrGRPCUnavailable,
		"timeout":     port.ErrGRPCTimeout,
		"internal":    port.ErrGRPCInternal,
		"plain":       errors.New("boom"),
	}
	for name, cause := range cases {
		t.Run(name, func(t *testing.T) {
			f := newFixture(socketsession.RoleUserWeb, &fakeDeviceSync{err: cause})

			err := f.handler.handle(context.Background(), testSocketID, payloadArgs(validSessionID, 1))

			require.Error(t, err)
			assert.ErrorIs(t, err, cause)
			assert.Empty(t, f.dispatch.emissions)
		})
	}
}

func TestHandle_MissingSessionIsSilent(t *testing.T) {
	d := &fakeDispatcher{}
	svc := &fakeDeviceSync{}
	h := NewHandler(svc, d, nil, fakeSessions{})

	require.NoError(t, h.handle(context.Background(), testSocketID, payloadArgs(validSessionID, 1)))

	assert.Empty(t, svc.calls)
	assert.Empty(t, d.emissions)
}

func TestHandle_EmitFailureIsSwallowed(t *testing.T) {
	f := newFixture(socketsession.RoleUserWeb, &fakeDeviceSync{})
	f.dispatch.emitLocalErr = errors.New("socket gone")

	require.NoError(t, f.handler.handle(context.Background(), testSocketID, payloadArgs(validSessionID, 1)))
	require.NoError(t, f.handler.handle(context.Background(), testSocketID, nil))
}

func TestHandle_MaxInt32BatchIndexReachesService(t *testing.T) {
	f := newFixture(socketsession.RoleUserWeb, &fakeDeviceSync{err: devicesync.ErrBatchNotFound})

	require.NoError(t, f.handler.handle(context.Background(), testSocketID, payloadArgs(validSessionID, math.MaxInt32)))

	require.Len(t, f.svc.calls, 1)
	assert.EqualValues(t, math.MaxInt32, f.svc.calls[0].BatchIndex)
}

func TestIsInvalidPayload(t *testing.T) {
	assert.True(t, isInvalidPayload(devicesync.ErrSessionNotFound))
	assert.True(t, isInvalidPayload(&devicesync.ValidationError{}))
	assert.False(t, isInvalidPayload(devicesync.ErrAdminNotAllowed))
	assert.False(t, isInvalidPayload(port.ErrGRPCUnavailable))
}

func TestEvent(t *testing.T) {
	assert.Equal(t, "sync:device:bootstrap:get:conversions", Handler{}.Event())
}
