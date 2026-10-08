package callrestartice

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"socket-gateway-service/internal/application/port"
	"socket-gateway-service/internal/application/service/callrestarticevalidator"
	"socket-gateway-service/internal/application/socketsession"
	"socket-gateway-service/internal/domain/call"
	"socket-gateway-service/internal/domain/event"
	domainresponse "socket-gateway-service/internal/domain/response"
	"socket-gateway-service/internal/domain/routing"
	mediapb "socket-gateway-service/internal/infrastructure/grpc/gen/media/v1"
)

const (
	testSocketID    = "sock-1"
	testUserID      = "user-1"
	testDeviceID    = "device-1"
	testCallRoomID  = "018f1234-5678-7890-abcd-ef1234567890"
	testTransportID = "transport-1"
	testICEParams   = `{"iceLite":true}`
)

func TestRestartIce_Success(t *testing.T) {
	state := &stubCallState{}
	dispatch := &stubDispatcher{}
	media := &stubMedia{
		restartIce: func(_ context.Context, req *mediapb.RestartIceRequest) (*mediapb.RestartIceResponse, error) {
			assert.Equal(t, testCallRoomID, req.RoomId)
			assert.Equal(t, testDeviceID, req.DeviceId)
			assert.Equal(t, testTransportID, req.TransportId)
			return &mediapb.RestartIceResponse{IceParameters: testICEParams}, nil
		},
	}
	h := newTestHandler(state, media, dispatch)

	err := h.handle(context.Background(), testSocketID, []any{map[string]any{
		"callRoomId":  testCallRoomID,
		"transportId": testTransportID,
	}})
	require.NoError(t, err)
	assert.Equal(t, 1, media.restartCalls)
	assert.Equal(t, 1, state.requireMemberCalls)
	assert.Equal(t, 0, state.updateStatusCalls)
	assert.Equal(t, 0, state.addMemberCalls)
	assert.Equal(t, 0, state.removeMemberCalls)
	assert.Empty(t, dispatch.deviceCalls)
	require.Len(t, dispatch.emitCalls, 1)
	ack := mustAck(t, dispatch.emitCalls[0].payload)
	assert.Equal(t, event.CallRestartIceAck, ack.Event)
	assert.Equal(t, domainresponse.StatusSuccess, ack.Status)
	assert.True(t, ack.Data.Success)
	assert.Equal(t, testCallRoomID, ack.Data.CallRoomID)
	assert.Equal(t, testTransportID, ack.Data.TransportID)
	assert.Equal(t, testICEParams, ack.Data.IceParameters)
}

func TestRestartIce_NotMember_NotFound(t *testing.T) {
	state := &stubCallState{requireMemberErr: call.ErrNotCallMember}
	dispatch := &stubDispatcher{}
	media := &stubMedia{}
	h := newTestHandler(state, media, dispatch)

	err := h.handle(context.Background(), testSocketID, []any{map[string]any{
		"callRoomId":  testCallRoomID,
		"transportId": testTransportID,
	}})
	require.NoError(t, err)
	assert.Equal(t, 0, media.restartCalls)
	assert.Equal(t, 0, state.updateStatusCalls)
	require.Len(t, dispatch.emitCalls, 1)
	got := mustRoomRef(t, dispatch.emitCalls[0].payload)
	assert.Equal(t, event.CallNotFound, got.Event)
	assert.Equal(t, testCallRoomID, got.Data.CallRoomID)
}

func TestRestartIce_EmptyTransportID_BadRequest(t *testing.T) {
	errorsStub := &stubErrors{}
	media := &stubMedia{}
	h := newTestHandler(&stubCallState{}, media, &stubDispatcher{})
	h.errors = errorsStub

	err := h.handle(context.Background(), testSocketID, []any{map[string]any{
		"callRoomId":  testCallRoomID,
		"transportId": "",
	}})
	require.NoError(t, err)
	assert.Equal(t, 1, errorsStub.badRequest)
	assert.Equal(t, 0, media.restartCalls)
}

func TestRestartIce_InvalidCallRoomID_BadRequest(t *testing.T) {
	errorsStub := &stubErrors{}
	media := &stubMedia{}
	h := newTestHandler(&stubCallState{}, media, &stubDispatcher{})
	h.errors = errorsStub

	err := h.handle(context.Background(), testSocketID, []any{map[string]any{
		"callRoomId":  "not-a-uuidv7",
		"transportId": testTransportID,
	}})
	require.NoError(t, err)
	assert.Equal(t, 1, errorsStub.badRequest)
	assert.Equal(t, 0, media.restartCalls)
}

func TestRestartIce_MediaNotFound_AckSuccessFalse(t *testing.T) {
	testRestartIceGone(t, fmt.Errorf("%w: transport", port.ErrGRPCNotFound))
}

func TestRestartIce_MediaFailedPrecondition_AckSuccessFalse(t *testing.T) {
	testRestartIceGone(t, fmt.Errorf("%w: closed", port.ErrGRPCFailedPrecondition))
}

func TestRestartIce_MediaInvalidArgument_AckSuccessFalse(t *testing.T) {
	testRestartIceGone(t, fmt.Errorf("%w: transport", port.ErrGRPCInvalidArgument))
}

func testRestartIceGone(t *testing.T, mediaErr error) {
	t.Helper()
	state := &stubCallState{}
	dispatch := &stubDispatcher{}
	media := &stubMedia{
		restartIce: func(context.Context, *mediapb.RestartIceRequest) (*mediapb.RestartIceResponse, error) {
			return nil, mediaErr
		},
	}
	h := newTestHandler(state, media, dispatch)

	err := h.handle(context.Background(), testSocketID, []any{map[string]any{
		"callRoomId":  testCallRoomID,
		"transportId": testTransportID,
	}})
	require.NoError(t, err)
	assert.Equal(t, 1, media.restartCalls)
	assert.Equal(t, 0, state.updateStatusCalls)
	assert.Equal(t, 0, state.addMemberCalls)
	assert.Equal(t, 0, state.removeMemberCalls)
	require.Len(t, dispatch.emitCalls, 1)
	ack := mustAck(t, dispatch.emitCalls[0].payload)
	assert.Equal(t, event.CallRestartIceAck, ack.Event)
	assert.False(t, ack.Data.Success)
	assert.Equal(t, testCallRoomID, ack.Data.CallRoomID)
	assert.Equal(t, testTransportID, ack.Data.TransportID)
	assert.Empty(t, ack.Data.IceParameters)
}

func TestRestartIce_MediaUnavailable_InternalError(t *testing.T) {
	media := &stubMedia{
		restartIce: func(context.Context, *mediapb.RestartIceRequest) (*mediapb.RestartIceResponse, error) {
			return nil, fmt.Errorf("%w: down", port.ErrGRPCUnavailable)
		},
	}
	h := newTestHandler(&stubCallState{}, media, &stubDispatcher{})

	err := h.handle(context.Background(), testSocketID, []any{map[string]any{
		"callRoomId":  testCallRoomID,
		"transportId": testTransportID,
	}})
	require.Error(t, err)
	assert.ErrorIs(t, err, port.ErrGRPCUnavailable)
	assert.Equal(t, 1, media.restartCalls)
}

func newTestHandler(state *stubCallState, media *stubMedia, dispatch *stubDispatcher) *Handler {
	return NewHandler(
		callrestarticevalidator.NewService(),
		&stubSessions{session: socketsession.UserSessionData{UserID: testUserID, DeviceID: testDeviceID}},
		state,
		media,
		dispatch,
		&stubErrors{},
	)
}

func mustAck(t *testing.T, payload any) domainresponse.ResponsePayload[call.RestartIceAckData] {
	t.Helper()
	got, ok := payload.(domainresponse.ResponsePayload[call.RestartIceAckData])
	require.True(t, ok)
	return got
}

func mustRoomRef(t *testing.T, payload any) domainresponse.ResponsePayload[call.CallRoomRef] {
	t.Helper()
	got, ok := payload.(domainresponse.ResponsePayload[call.CallRoomRef])
	require.True(t, ok)
	return got
}

type stubSessions struct {
	session socketsession.UserSessionData
}

func (s *stubSessions) Set(string, socketsession.UserSessionData) {}
func (s *stubSessions) Get(string) (socketsession.UserSessionData, bool) {
	return s.session, s.session.UserID != ""
}
func (s *stubSessions) Delete(string) {}
func (s *stubSessions) UpdateTokenExpireTime(string, time.Time) bool {
	return false
}
func (s *stubSessions) SetActive(string, bool) (bool, bool) { return false, false }

type stubCallState struct {
	requireMemberErr   error
	requireMemberCalls int
	updateStatusCalls  int
	addMemberCalls     int
	removeMemberCalls  int
}

func (s *stubCallState) CreateCall(context.Context, string, call.CallSignalingData) error {
	return nil
}
func (s *stubCallState) GetCall(context.Context, string) (call.CallSignalingData, bool, error) {
	return call.CallSignalingData{}, false, nil
}
func (s *stubCallState) RequireCall(context.Context, string) (call.CallSignalingData, error) {
	return call.CallSignalingData{}, nil
}
func (s *stubCallState) UpdateCallStatus(context.Context, string, call.CallStatus) error {
	s.updateStatusCalls++
	return nil
}
func (s *stubCallState) RequireCallMember(context.Context, string, string) (call.CallSignalingData, error) {
	s.requireMemberCalls++
	if s.requireMemberErr != nil {
		return call.CallSignalingData{}, s.requireMemberErr
	}
	return call.CallSignalingData{}, nil
}
func (s *stubCallState) AddCallMember(context.Context, string, string, string) error {
	s.addMemberCalls++
	return nil
}
func (s *stubCallState) ClaimDirectAccept(context.Context, string, string, string, string) (call.DirectAcceptClaim, error) {
	return call.DirectAcceptClaimed, nil
}
func (s *stubCallState) RemoveCallMember(context.Context, string, string) error {
	s.removeMemberCalls++
	return nil
}
func (s *stubCallState) ListCallMembers(context.Context, string, string) ([]call.CallMember, error) {
	return nil, nil
}

type stubDispatcher struct {
	mu        sync.Mutex
	emitCalls []struct {
		socketID string
		payload  any
	}
	deviceCalls []struct {
		userID   string
		deviceID string
		payload  any
	}
}

func (d *stubDispatcher) EmitLocal(_ context.Context, socketID string, payload any) error {
	d.mu.Lock()
	d.emitCalls = append(d.emitCalls, struct {
		socketID string
		payload  any
	}{socketID, payload})
	d.mu.Unlock()
	return nil
}
func (d *stubDispatcher) RouteToUser(context.Context, string, any) error    { return nil }
func (d *stubDispatcher) RouteToUsers(context.Context, []string, any) error { return nil }
func (d *stubDispatcher) RouteToDevice(_ context.Context, userID, deviceID string, payload any) error {
	d.mu.Lock()
	d.deviceCalls = append(d.deviceCalls, struct {
		userID   string
		deviceID string
		payload  any
	}{userID, deviceID, payload})
	d.mu.Unlock()
	return nil
}
func (d *stubDispatcher) Route(context.Context, routing.OutboundMessage) (routing.DeliveryOutcome, error) {
	return routing.DeliveryOutcome{}, nil
}

type stubErrors struct {
	badRequest int
}

func (e *stubErrors) EmitBadRequest(context.Context, string) error {
	e.badRequest++
	return nil
}
func (*stubErrors) EmitInternalError(context.Context, string) error      { return nil }
func (*stubErrors) EmitNotFound(context.Context, string) error           { return nil }
func (*stubErrors) EmitAccessDenied(context.Context, string) error       { return nil }
func (*stubErrors) EmitAccessTokenExpired(context.Context, string) error { return nil }

type stubMedia struct {
	mu           sync.Mutex
	restartCalls int
	restartIce   func(context.Context, *mediapb.RestartIceRequest) (*mediapb.RestartIceResponse, error)
}

func (m *stubMedia) CreateRoom(context.Context, *mediapb.CreateRoomRequest) (*mediapb.CreateRoomResponse, error) {
	return nil, errors.New("unexpected CreateRoom")
}
func (m *stubMedia) LeaveRoom(context.Context, *mediapb.LeaveRoomRequest) (*mediapb.LeaveRoomResponse, error) {
	return nil, errors.New("unexpected LeaveRoom")
}
func (m *stubMedia) EndRoom(context.Context, *mediapb.EndRoomRequest) (*mediapb.EndRoomResponse, error) {
	return nil, errors.New("unexpected EndRoom")
}
func (m *stubMedia) CreateWebRtcTransport(context.Context, *mediapb.CreateWebRtcTransportRequest) (*mediapb.CreateWebRtcTransportResponse, error) {
	return nil, errors.New("unexpected CreateWebRtcTransport")
}
func (m *stubMedia) ConnectWebRtcTransport(context.Context, *mediapb.ConnectWebRtcTransportRequest) (*mediapb.ConnectWebRtcTransportResponse, error) {
	return nil, errors.New("unexpected ConnectWebRtcTransport")
}
func (m *stubMedia) RestartIce(ctx context.Context, req *mediapb.RestartIceRequest) (*mediapb.RestartIceResponse, error) {
	m.mu.Lock()
	m.restartCalls++
	m.mu.Unlock()
	if m.restartIce != nil {
		return m.restartIce(ctx, req)
	}
	return nil, errors.New("unexpected RestartIce")
}
func (m *stubMedia) Produce(context.Context, *mediapb.ProduceRequest) (*mediapb.ProduceResponse, error) {
	return nil, errors.New("unexpected Produce")
}
func (m *stubMedia) Consume(context.Context, *mediapb.ConsumeRequest) (*mediapb.ConsumeResponse, error) {
	return nil, errors.New("unexpected Consume")
}
func (m *stubMedia) SetConsumerPreferredLayers(context.Context, *mediapb.SetConsumerPreferredLayersRequest) (*mediapb.SetConsumerPreferredLayersResponse, error) {
	return nil, errors.New("unexpected SetConsumerPreferredLayers")
}
func (m *stubMedia) GetProducers(context.Context, *mediapb.GetProducersRequest) (*mediapb.GetProducersResponse, error) {
	return nil, errors.New("unexpected GetProducers")
}
func (m *stubMedia) MuteProducer(context.Context, *mediapb.MuteProducerRequest) (*mediapb.MuteProducerResponse, error) {
	return nil, errors.New("unexpected MuteProducer")
}
func (m *stubMedia) UnmuteProducer(context.Context, *mediapb.UnmuteProducerRequest) (*mediapb.UnmuteProducerResponse, error) {
	return nil, errors.New("unexpected UnmuteProducer")
}
func (m *stubMedia) CoturnConfig(context.Context, *mediapb.CoturnConfigRequest) (*mediapb.CoturnConfigResponse, error) {
	return nil, errors.New("unexpected CoturnConfig")
}
