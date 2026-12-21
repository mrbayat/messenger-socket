package syncdevicebootstrapbatch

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
	testPrimary  = "01890a5d-ac96-774b-bcce-b302099a8059"
	testWeb      = "01890a5d-ac96-774b-bcce-b302099a8058"
	testTarget   = "web-device-1"
	codeInvalid  = "INVALID_PAYLOAD"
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
	calls []devicesync.AppendBatchRequest
	resp  devicesync.AppendBatchResponse
	err   error
}

func (f *fakeDeviceSync) AppendBatch(_ context.Context, req devicesync.AppendBatchRequest) (devicesync.AppendBatchResponse, error) {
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
	return fixture{handler: NewHandler(svc, d, nil, sessions), dispatch: d, svc: svc}
}

func appended(outcome devicesync.BatchOutcome, nextBatch, totalBatches int32) devicesync.AppendBatchResponse {
	return devicesync.AppendBatchResponse{
		Session: devicesync.Session{
			SessionID: validSessionID, DeviceID: testWeb, UserID: testUserID, PrimaryDeviceID: testPrimary,
			Status: "in_progress", NextBatchIndex: nextBatch, TotalBatches: totalBatches,
		},
		Outcome: outcome,
	}
}

func batchArgs(index any, conversations any, clientState any) []any {
	m := map[string]any{"sessionId": validSessionID, "targetDeviceId": testTarget}
	if index != nil {
		m["batchIndex"] = index
	}
	if conversations != nil {
		m["conversations"] = conversations
	}
	if clientState != nil {
		m["clientState"] = clientState
	}
	return []any{m}
}

func oneConversation() []any {
	return []any{map[string]any{
		"conversationId":        validChatID,
		"receiverUserId":        validDeviceID,
		"receiverUnreadMessage": 0,
		"messages": []any{map[string]any{
			"messageId": validMessageID, "messageType": "text", "isOutgoing": true,
			"ciphertext": "YWJj", "timestamp": 1,
		}},
	}}
}

func cancelledJSON() string {
	return fmt.Sprintf(`{"event":"sync:device:bootstrap:cancelled","status":"success","data":{"sessionId":%q}}`, validSessionID)
}

func relayJSON(batchIndex int, isLast bool) string {
	return fmt.Sprintf(`{"event":"sync:device:bootstrap:batch:ack","status":"success","data":{"sessionId":%q,"batchIndex":%d,"isLastBatch":%t}}`,
		validSessionID, batchIndex, isLast)
}

func ackJSON(nextBatch, batchIndex int, isLast bool) string {
	return fmt.Sprintf(`{"event":"sync:device:bootstrap:batch:ack","status":"success","data":{"sessionId":%q,"nextBatchIndex":%d,"targetDeviceId":%q,"batchIndex":%d,"isLastBatch":%t}}`,
		validSessionID, nextBatch, testTarget, batchIndex, isLast)
}

func assertRelayThenAck(t *testing.T, f fixture, nextBatch, batchIndex int, isLast bool) {
	t.Helper()
	require.Len(t, f.dispatch.emissions, 2)
	relay, ack := f.dispatch.emissions[0], f.dispatch.emissions[1]
	assert.Equal(t, "RouteToDevice", relay.kind)
	assert.Equal(t, testUserID, relay.userID)
	assert.Equal(t, testWeb, relay.deviceID)
	assert.JSONEq(t, relayJSON(batchIndex, isLast), relay.json)
	assert.Equal(t, "EmitLocal", ack.kind)
	assert.Equal(t, testSocketID, ack.socketID)
	assert.JSONEq(t, ackJSON(nextBatch, batchIndex, isLast), ack.json)
}

func TestHandle_AppliedNonLastRelaysThenAcks(t *testing.T) {
	f := newFixture(&fakeDeviceSync{resp: appended(devicesync.BatchOutcomeApplied, 2, 3)}, true)

	require.NoError(t, f.handler.handle(context.Background(), testSocketID, batchArgs(1, oneConversation(), nil)))

	assertRelayThenAck(t, f, 2, 1, false)
}

func TestHandle_LastBatchIsDerivedFromSessionTotals(t *testing.T) {
	f := newFixture(&fakeDeviceSync{resp: appended(devicesync.BatchOutcomeApplied, 3, 3)}, true)

	require.NoError(t, f.handler.handle(context.Background(), testSocketID, batchArgs(3, oneConversation(), nil)))

	assertRelayThenAck(t, f, 3, 3, true)
}

func TestHandle_ZeroTotalBatchesIsNeverLast(t *testing.T) {
	f := newFixture(&fakeDeviceSync{resp: appended(devicesync.BatchOutcomeApplied, 1, 0)}, true)

	require.NoError(t, f.handler.handle(context.Background(), testSocketID, batchArgs(0, oneConversation(), nil)))

	assertRelayThenAck(t, f, 1, 0, false)
}

func TestHandle_DuplicateRebuildsSameFrames(t *testing.T) {
	f := newFixture(&fakeDeviceSync{resp: appended(devicesync.BatchOutcomeDuplicate, 2, 3)}, true)

	require.NoError(t, f.handler.handle(context.Background(), testSocketID, batchArgs(1, oneConversation(), nil)))

	assertRelayThenAck(t, f, 2, 1, false)
}

func TestHandle_IsLastIgnoresServiceIsLastBatchFlag(t *testing.T) {
	resp := appended(devicesync.BatchOutcomeApplied, 2, 3)
	resp.IsLastBatch = true
	f := newFixture(&fakeDeviceSync{resp: resp}, true)

	require.NoError(t, f.handler.handle(context.Background(), testSocketID, batchArgs(1, oneConversation(), nil)))

	assertRelayThenAck(t, f, 2, 1, false)
}

func TestHandle_RequestShape(t *testing.T) {
	f := newFixture(&fakeDeviceSync{resp: appended(devicesync.BatchOutcomeApplied, 2, 3)}, true)

	require.NoError(t, f.handler.handle(context.Background(), testSocketID, batchArgs(1, oneConversation(), nil)))

	require.Len(t, f.svc.calls, 1)
	req := f.svc.calls[0]
	assert.Equal(t, validSessionID, req.SessionID)
	assert.Equal(t, testTarget, req.TargetDeviceID)
	assert.Equal(t, testPrimary, req.CallerDeviceID)
	assert.EqualValues(t, 1, req.BatchIndex)
	assert.JSONEq(t, fmt.Sprintf(
		`[{"conversationId":%q,"receiverUserId":%q,"receiverUnreadMessage":0,"messages":[{"messageId":%q,"messageType":"text","isOutgoing":true,"ciphertext":"YWJj","timestamp":1}]}]`,
		validChatID, validDeviceID, validMessageID), string(req.Conversations))
	assert.Nil(t, req.ClientState)
}

func TestHandle_GroupConversationNumericKindIsForwardedAsString(t *testing.T) {
	// GROUP: no receiverUserId / receiverUnreadMessage, numeric
	// messageType kind on the wire — forwarded normalised to a string.
	group := []any{map[string]any{
		"conversationId": validChatID,
		"chatType":       "GROUP",
		"messages": []any{map[string]any{
			"messageId": validGroupMessageID, "messageType": 1, "isOutgoing": true,
			"ciphertext": "YWJj", "timestamp": 1,
		}},
	}}
	f := newFixture(&fakeDeviceSync{resp: appended(devicesync.BatchOutcomeApplied, 2, 3)}, true)

	require.NoError(t, f.handler.handle(context.Background(), testSocketID, batchArgs(1, group, nil)))

	require.Len(t, f.svc.calls, 1)
	assert.JSONEq(t, fmt.Sprintf(
		`[{"conversationId":%q,"chatType":"GROUP","messages":[{"messageId":%q,"messageType":"1","isOutgoing":true,"ciphertext":"YWJj","timestamp":1}]}]`,
		validChatID, validGroupMessageID), string(f.svc.calls[0].Conversations))
}

func TestHandle_GroupSystemPayloadIsForwardedAsIs(t *testing.T) {
	group := []any{map[string]any{
		"conversationId": validChatID,
		"chatType":       "GROUP",
		"messages": []any{map[string]any{
			"messageId": validGroupMessageID, "messageType": 2, "isOutgoing": true,
			"ciphertext": "YWJj", "timestamp": 1,
			"systemPayload": map[string]any{"action": "delete", "actorId": validDeviceID},
		}},
	}}
	f := newFixture(&fakeDeviceSync{resp: appended(devicesync.BatchOutcomeApplied, 2, 3)}, true)

	require.NoError(t, f.handler.handle(context.Background(), testSocketID, batchArgs(1, group, nil)))

	require.Len(t, f.svc.calls, 1)
	assert.JSONEq(t, fmt.Sprintf(
		`[{"conversationId":%q,"chatType":"GROUP","messages":[{"messageId":%q,"messageType":"2","isOutgoing":true,"ciphertext":"YWJj","timestamp":1,"systemPayload":{"action":"delete","actorId":%q}}]}]`,
		validChatID, validGroupMessageID, validDeviceID), string(f.svc.calls[0].Conversations))
}

func TestHandle_GroupNullSystemPayloadIsAcceptedAndStripped(t *testing.T) {
	group := []any{map[string]any{
		"conversationId": validChatID,
		"chatType":       "GROUP",
		"messages": []any{map[string]any{
			"messageId": validGroupMessageID, "messageType": 1, "isOutgoing": true,
			"ciphertext": "YWJj", "timestamp": 1,
			"systemPayload": nil,
		}},
	}}
	f := newFixture(&fakeDeviceSync{resp: appended(devicesync.BatchOutcomeApplied, 2, 3)}, true)

	require.NoError(t, f.handler.handle(context.Background(), testSocketID, batchArgs(1, group, nil)))

	require.Len(t, f.svc.calls, 1)
	assert.NotContains(t, string(f.svc.calls[0].Conversations), "systemPayload")
	assertRelayThenAck(t, f, 2, 1, false)
}

func TestHandle_DirectSystemPayloadIsStrippedNotRejected(t *testing.T) {
	direct := oneConversation()
	direct[0].(map[string]any)["messages"].([]any)[0].(map[string]any)["systemPayload"] = map[string]any{"a": 1}
	f := newFixture(&fakeDeviceSync{resp: appended(devicesync.BatchOutcomeApplied, 2, 3)}, true)

	require.NoError(t, f.handler.handle(context.Background(), testSocketID, batchArgs(1, direct, nil)))

	require.Len(t, f.svc.calls, 1)
	assert.NotContains(t, string(f.svc.calls[0].Conversations), "systemPayload")
	assertRelayThenAck(t, f, 2, 1, false)
}

func TestHandle_GroupConversationWithDirectWordIsRejected(t *testing.T) {
	group := []any{map[string]any{
		"conversationId": validChatID,
		"chatType":       "GROUP",
		"messages": []any{map[string]any{
			"messageId": validGroupMessageID, "messageType": "text", "isOutgoing": true,
			"ciphertext": "YWJj", "timestamp": 1,
		}},
	}}
	f := newFixture(&fakeDeviceSync{}, true)

	require.NoError(t, f.handler.handle(context.Background(), testSocketID, batchArgs(1, group, nil)))

	assert.Empty(t, f.svc.calls)
	require.Len(t, f.dispatch.emissions, 1)
	assert.JSONEq(t, cancelledJSON(), f.dispatch.emissions[0].json)
}

func TestHandle_EmptyConversationsAreSentAsEmptyArray(t *testing.T) {
	for name, conversations := range map[string]any{"missing": nil, "empty": []any{}} {
		t.Run(name, func(t *testing.T) {
			f := newFixture(&fakeDeviceSync{resp: appended(devicesync.BatchOutcomeApplied, 2, 3)}, true)

			require.NoError(t, f.handler.handle(context.Background(), testSocketID, batchArgs(1, conversations, nil)))

			require.Len(t, f.svc.calls, 1)
			assert.Equal(t, "[]", string(f.svc.calls[0].Conversations))
		})
	}
}

func TestHandle_ClientStateIsSentAsSeparateDocumentOnlyWhenPresent(t *testing.T) {
	f := newFixture(&fakeDeviceSync{resp: appended(devicesync.BatchOutcomeApplied, 2, 3)}, true)

	require.NoError(t, f.handler.handle(context.Background(), testSocketID,
		batchArgs(1, oneConversation(), map[string]any{"lockState": "YWJj"})))

	require.Len(t, f.svc.calls, 1)
	assert.Equal(t, `{"lockState":"YWJj"}`, string(f.svc.calls[0].ClientState))
	assert.Equal(t, byte('['), f.svc.calls[0].Conversations[0])
}

func TestHandle_GoldenConversationsBytesMatchPlainMarshal(t *testing.T) {
	raw := `{"sessionId":"` + validSessionID + `","targetDeviceId":"` + testTarget + `","batchIndex":1,"conversations":[` +
		`{"conversationId":"` + validChatID + `","receiverUserId":"` + validDeviceID + `","receiverDisplayName":"Ali","folderIds":["` + validDeviceID + `"],"receiverUnreadMessage":3,"messages":[` +
		`{"messageId":"` + validMessageID + `","messageType":"text","messageStatus":"READ","isForward":true,"isOutgoing":false,"ciphertext":"YWJj","timestamp":1700000000000,"canSeen":true},` +
		`{"messageId":"` + validDeviceID + `","messageType":"text","replyToMessageId":"` + validMessageID + `","isOutgoing":true,"ciphertext":"YWJj","timestamp":2,"isDeleted":true}]}],` +
		`"clientState":{"lockState":"YWJj"}}`
	f := newFixture(&fakeDeviceSync{resp: appended(devicesync.BatchOutcomeApplied, 2, 3)}, true)

	require.NoError(t, f.handler.handle(context.Background(), testSocketID, []any{raw}))

	var decoded batchPayload
	require.NoError(t, json.Unmarshal([]byte(raw), &decoded))
	want, err := json.Marshal(decoded.Conversations)
	require.NoError(t, err)
	require.Len(t, f.svc.calls, 1)
	assert.Equal(t, string(want), string(f.svc.calls[0].Conversations))
	assert.Equal(t, `{"lockState":"YWJj"}`, string(f.svc.calls[0].ClientState))
	assert.Contains(t, string(want), `"messageStatus":"READ"`)
	assert.Contains(t, string(want), `"replyToMessageId"`)
	assert.NotContains(t, string(want), `"canSeen":false`)
}

func TestHandle_MissingSessionIsSilent(t *testing.T) {
	f := newFixture(&fakeDeviceSync{}, false)

	require.NoError(t, f.handler.handle(context.Background(), testSocketID, batchArgs(1, oneConversation(), nil)))

	assert.Empty(t, f.svc.calls)
	assert.Empty(t, f.dispatch.emissions)
}

func TestHandle_UndecodablePayloadEmitsSyncError(t *testing.T) {
	cases := map[string][]any{
		"no args":     {},
		"nil arg":     {nil},
		"broken json": {`{"sessionId":`},
	}
	for name, args := range cases {
		t.Run(name, func(t *testing.T) {
			f := newFixture(&fakeDeviceSync{}, true)

			require.NoError(t, f.handler.handle(context.Background(), testSocketID, args))

			assert.Empty(t, f.svc.calls)
			require.Len(t, f.dispatch.emissions, 1)
			assert.Equal(t, "EmitLocal", f.dispatch.emissions[0].kind)
			assert.Equal(t, testSocketID, f.dispatch.emissions[0].socketID)
			assert.JSONEq(t, fmt.Sprintf(`{"event":"sync:error","status":"error","data":{"code":%q}}`, codeInvalid), f.dispatch.emissions[0].json)
		})
	}
}

func TestHandle_InvalidShapeCancelsToSocketOnlyWithoutRPC(t *testing.T) {
	cases := map[string][]any{
		"missing batch index":   batchArgs(nil, oneConversation(), nil),
		"negative batch index":  batchArgs(-1, oneConversation(), nil),
		"batch index over i32":  batchArgs(int64(math.MaxInt32)+1, oneConversation(), nil),
		"client state on 2nd":   batchArgs(2, oneConversation(), map[string]any{"lockState": "YWJj"}),
		"bad conversation":      batchArgs(1, []any{map[string]any{"conversationId": "x"}}, nil),
		"bad lock state base64": batchArgs(1, oneConversation(), map[string]any{"lockState": "%%%"}),
	}
	for name, args := range cases {
		t.Run(name, func(t *testing.T) {
			f := newFixture(&fakeDeviceSync{}, true)

			require.NoError(t, f.handler.handle(context.Background(), testSocketID, args))

			assert.Empty(t, f.svc.calls)
			require.Len(t, f.dispatch.emissions, 1)
			assert.Equal(t, "EmitLocal", f.dispatch.emissions[0].kind)
			assert.Equal(t, testSocketID, f.dispatch.emissions[0].socketID)
			assert.JSONEq(t, cancelledJSON(), f.dispatch.emissions[0].json)
		})
	}
}

func TestHandle_MaxInt32BatchIndexReachesService(t *testing.T) {
	f := newFixture(&fakeDeviceSync{err: devicesync.ErrBatchOutOfOrder}, true)

	require.NoError(t, f.handler.handle(context.Background(), testSocketID, batchArgs(math.MaxInt32, oneConversation(), nil)))

	require.Len(t, f.svc.calls, 1)
	assert.EqualValues(t, math.MaxInt32, f.svc.calls[0].BatchIndex)
}

func TestHandle_ServiceRejectionsCancelToSocketAndWeb(t *testing.T) {
	cases := map[string]error{
		"session not found":  devicesync.ErrSessionNotFound,
		"session mismatch":   devicesync.ErrSessionMismatch,
		"not primary":        devicesync.ErrNotPrimaryDevice,
		"not in progress":    devicesync.ErrSessionNotInProgress,
		"out of order":       devicesync.ErrBatchOutOfOrder,
		"size exceeded":      devicesync.ErrBatchSizeExceeded,
		"payload too large":  devicesync.ErrPayloadTooLarge,
		"validation":         &devicesync.ValidationError{},
		"wrapped validation": fmt.Errorf("%w: %w", &devicesync.ValidationError{}, port.ErrGRPCInvalidArgument),
		"wrapped sentinel":   fmt.Errorf("%w: %w", devicesync.ErrBatchOutOfOrder, port.ErrGRPCFailedPrecondition),
	}
	for name, cause := range cases {
		t.Run(name, func(t *testing.T) {
			f := newFixture(&fakeDeviceSync{err: cause}, true)

			require.NoError(t, f.handler.handle(context.Background(), testSocketID, batchArgs(1, oneConversation(), nil)))

			require.Len(t, f.dispatch.emissions, 2)
			assert.Equal(t, "EmitLocal", f.dispatch.emissions[0].kind)
			assert.Equal(t, testSocketID, f.dispatch.emissions[0].socketID)
			assert.JSONEq(t, cancelledJSON(), f.dispatch.emissions[0].json)
			assert.Equal(t, "RouteToDevice", f.dispatch.emissions[1].kind)
			assert.Equal(t, testUserID, f.dispatch.emissions[1].userID)
			assert.Equal(t, testTarget, f.dispatch.emissions[1].deviceID)
			assert.JSONEq(t, cancelledJSON(), f.dispatch.emissions[1].json)
		})
	}
}

func TestHandle_ZeroBatchIndexPassesShapeCheckAndServiceRejects(t *testing.T) {
	f := newFixture(&fakeDeviceSync{err: devicesync.ErrBatchOutOfOrder}, true)

	require.NoError(t, f.handler.handle(context.Background(), testSocketID, batchArgs(0, oneConversation(), nil)))

	require.Len(t, f.svc.calls, 1)
	assert.EqualValues(t, 0, f.svc.calls[0].BatchIndex)
	require.Len(t, f.dispatch.emissions, 2)
	assert.Equal(t, "RouteToDevice", f.dispatch.emissions[1].kind)
}

func TestHandle_InfrastructureErrorsCancelToSocketAndPropagate(t *testing.T) {
	cases := map[string]error{
		"unavailable":     port.ErrGRPCUnavailable,
		"timeout":         port.ErrGRPCTimeout,
		"internal":        port.ErrGRPCInternal,
		"unauthenticated": port.ErrGRPCUnauthenticated,
		"admin":           devicesync.ErrAdminNotAllowed,
		"plain":           errors.New("boom"),
	}
	for name, cause := range cases {
		t.Run(name, func(t *testing.T) {
			f := newFixture(&fakeDeviceSync{err: cause}, true)

			err := f.handler.handle(context.Background(), testSocketID, batchArgs(1, oneConversation(), nil))

			require.Error(t, err)
			assert.ErrorIs(t, err, cause)
			require.Len(t, f.dispatch.emissions, 1)
			assert.Equal(t, "EmitLocal", f.dispatch.emissions[0].kind)
			assert.Equal(t, testSocketID, f.dispatch.emissions[0].socketID)
			assert.JSONEq(t, cancelledJSON(), f.dispatch.emissions[0].json)
		})
	}
}

func TestHandle_UnexpectedOutcomeIsAServerError(t *testing.T) {
	for _, outcome := range []devicesync.BatchOutcome{devicesync.BatchOutcomeUnspecified, "mystery"} {
		t.Run(string(outcome), func(t *testing.T) {
			f := newFixture(&fakeDeviceSync{resp: appended(outcome, 2, 3)}, true)

			err := f.handler.handle(context.Background(), testSocketID, batchArgs(1, oneConversation(), nil))

			require.Error(t, err)
			assert.Contains(t, err.Error(), "unexpected outcome")
			require.Len(t, f.dispatch.emissions, 1)
			assert.JSONEq(t, cancelledJSON(), f.dispatch.emissions[0].json)
		})
	}
}

func TestHandle_RelayAndAckFailuresDoNotChangeResult(t *testing.T) {
	f := newFixture(&fakeDeviceSync{resp: appended(devicesync.BatchOutcomeApplied, 2, 3)}, true)
	f.dispatch.emitLocalErr = errors.New("socket gone")
	f.dispatch.routeDeviceErr = errors.New("route down")

	require.NoError(t, f.handler.handle(context.Background(), testSocketID, batchArgs(1, oneConversation(), nil)))
	assert.Len(t, f.dispatch.emissions, 2)
}

func TestIsRejection(t *testing.T) {
	assert.True(t, isRejection(devicesync.ErrSessionNotFound))
	assert.True(t, isRejection(&devicesync.ValidationError{}))
	assert.False(t, isRejection(devicesync.ErrBootstrapNotAllowed))
	assert.False(t, isRejection(port.ErrGRPCInvalidArgument))
	assert.False(t, isRejection(errors.New("boom")))
}

func TestEvent(t *testing.T) {
	assert.Equal(t, "sync:device:bootstrap:batch", Handler{}.Event())
}
