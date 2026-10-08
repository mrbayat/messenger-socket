package callmutetoggle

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
	"socket-gateway-service/internal/application/service/callmutetogglevalidator"
	"socket-gateway-service/internal/application/socketsession"
	"socket-gateway-service/internal/domain/call"
	"socket-gateway-service/internal/domain/event"
	domainresponse "socket-gateway-service/internal/domain/response"
	"socket-gateway-service/internal/domain/routing"
	mediapb "socket-gateway-service/internal/infrastructure/grpc/gen/media/v1"
)

const (
	testSocketID   = "sock-1"
	testUserID     = "user-1"
	testDeviceID   = "device-1"
	testCallRoomID = "018f1234-5678-7890-abcd-ef1234567890"
	testProducerID = "producer-1"
	otherUserID    = "user-2"
	otherDeviceID  = "device-2"
)

func TestMuteToggle_KindOmitted_DefaultsToAudio(t *testing.T) {
	state := &stubCallState{members: []call.CallMember{
		{UserID: otherUserID, DeviceID: otherDeviceID},
		{UserID: testUserID, DeviceID: testDeviceID},
	}}
	dispatch := &stubDispatcher{}
	var gotKind string
	media := &stubMedia{
		mute: func(_ context.Context, req *mediapb.MuteProducerRequest) (*mediapb.MuteProducerResponse, error) {
			assert.Equal(t, testCallRoomID, req.RoomId)
			assert.Equal(t, testDeviceID, req.DeviceId)
			assert.Equal(t, testProducerID, req.ProducerId)
			gotKind = req.Kind
			return &mediapb.MuteProducerResponse{Success: true}, nil
		},
	}
	h := newTestHandler(state, media, dispatch)

	err := h.handle(context.Background(), testSocketID, []any{map[string]any{
		"callRoomId": testCallRoomID,
		"producerId": testProducerID,
		"muted":      true,
	}})
	require.NoError(t, err)
	assert.Equal(t, "audio", gotKind)
	assert.Equal(t, 1, media.muteCalls)
	assert.Equal(t, 0, media.unmuteCalls)
	require.Len(t, dispatch.emitCalls, 1)
	ack := mustAck(t, dispatch.emitCalls[0].payload)
	assert.Equal(t, event.CallMuteToggleAck, ack.Event)
	assert.True(t, ack.Data.Muted)
	require.Len(t, dispatch.deviceCalls, 1)
	assert.Equal(t, otherUserID, dispatch.deviceCalls[0].userID)
	assert.Equal(t, otherDeviceID, dispatch.deviceCalls[0].deviceID)
	notify := mustNotify(t, dispatch.deviceCalls[0].payload)
	assert.Equal(t, event.CallMuted, notify.Event)
	assert.Equal(t, testCallRoomID, notify.Data.CallRoomID)
	assert.Equal(t, testDeviceID, notify.Data.DeviceID)
	assert.Equal(t, call.MediaKindAudio, notify.Data.Kind)
	assert.Equal(t, testDeviceID, state.lastExclude)
}

func TestMuteToggle_KindVideo_RPCAndFanOutCarryVideo(t *testing.T) {
	state := &stubCallState{members: []call.CallMember{
		{UserID: otherUserID, DeviceID: otherDeviceID},
	}}
	dispatch := &stubDispatcher{}
	var gotKind string
	media := &stubMedia{
		mute: func(_ context.Context, req *mediapb.MuteProducerRequest) (*mediapb.MuteProducerResponse, error) {
			gotKind = req.Kind
			return &mediapb.MuteProducerResponse{Success: true}, nil
		},
	}
	h := newTestHandler(state, media, dispatch)

	err := h.handle(context.Background(), testSocketID, []any{map[string]any{
		"callRoomId": testCallRoomID,
		"producerId": testProducerID,
		"muted":      true,
		"kind":       "video",
	}})
	require.NoError(t, err)
	assert.Equal(t, "video", gotKind)
	assert.Equal(t, 1, media.muteCalls)
	require.Len(t, dispatch.deviceCalls, 1)
	notify := mustNotify(t, dispatch.deviceCalls[0].payload)
	assert.Equal(t, event.CallMuted, notify.Event)
	assert.Equal(t, call.MediaKindVideo, notify.Data.Kind)
	assert.Equal(t, testDeviceID, notify.Data.DeviceID)
}

func TestMuteToggle_UnmuteKindVideo(t *testing.T) {
	state := &stubCallState{members: []call.CallMember{
		{UserID: otherUserID, DeviceID: otherDeviceID},
	}}
	dispatch := &stubDispatcher{}
	var gotKind string
	media := &stubMedia{
		unmute: func(_ context.Context, req *mediapb.UnmuteProducerRequest) (*mediapb.UnmuteProducerResponse, error) {
			gotKind = req.Kind
			return &mediapb.UnmuteProducerResponse{Success: true}, nil
		},
	}
	h := newTestHandler(state, media, dispatch)

	err := h.handle(context.Background(), testSocketID, []any{map[string]any{
		"callRoomId": testCallRoomID,
		"producerId": testProducerID,
		"muted":      false,
		"kind":       "video",
	}})
	require.NoError(t, err)
	assert.Equal(t, "video", gotKind)
	assert.Equal(t, 0, media.muteCalls)
	assert.Equal(t, 1, media.unmuteCalls)
	require.Len(t, dispatch.deviceCalls, 1)
	notify := mustNotify(t, dispatch.deviceCalls[0].payload)
	assert.Equal(t, event.CallUnmuted, notify.Event)
	assert.Equal(t, call.MediaKindVideo, notify.Data.Kind)
}

func TestMuteToggle_InvalidKind_BadRequest(t *testing.T) {
	errorsStub := &stubErrors{}
	media := &stubMedia{}
	h := newTestHandler(&stubCallState{}, media, &stubDispatcher{})
	h.errors = errorsStub

	err := h.handle(context.Background(), testSocketID, []any{map[string]any{
		"callRoomId": testCallRoomID,
		"producerId": testProducerID,
		"muted":      true,
		"kind":       "screen",
	}})
	require.NoError(t, err)
	assert.Equal(t, 1, errorsStub.badRequest)
	assert.Equal(t, 0, media.muteCalls)
	assert.Equal(t, 0, media.unmuteCalls)
}

func TestMuteToggle_NotMember_NotFound(t *testing.T) {
	state := &stubCallState{requireMemberErr: call.ErrNotCallMember}
	dispatch := &stubDispatcher{}
	media := &stubMedia{}
	h := newTestHandler(state, media, dispatch)

	err := h.handle(context.Background(), testSocketID, []any{map[string]any{
		"callRoomId": testCallRoomID,
		"producerId": testProducerID,
		"muted":      true,
	}})
	require.NoError(t, err)
	assert.Equal(t, 0, media.muteCalls)
	require.Len(t, dispatch.emitCalls, 1)
	got := mustRoomRef(t, dispatch.emitCalls[0].payload)
	assert.Equal(t, event.CallNotFound, got.Event)
	assert.Equal(t, testCallRoomID, got.Data.CallRoomID)
	assert.Empty(t, dispatch.deviceCalls)
}

func TestMuteToggle_MediaNotFound_CallNotFoundNotISE(t *testing.T) {
	state := &stubCallState{}
	dispatch := &stubDispatcher{}
	errorsStub := &stubErrors{}
	media := &stubMedia{
		mute: func(context.Context, *mediapb.MuteProducerRequest) (*mediapb.MuteProducerResponse, error) {
			return nil, fmt.Errorf("%w: no video producer", port.ErrGRPCNotFound)
		},
	}
	h := newTestHandler(state, media, dispatch)
	h.errors = errorsStub

	err := h.handle(context.Background(), testSocketID, []any{map[string]any{
		"callRoomId": testCallRoomID,
		"producerId": testProducerID,
		"muted":      true,
		"kind":       "video",
	}})
	require.NoError(t, err)
	assert.Equal(t, 1, media.muteCalls)
	assert.Equal(t, 0, errorsStub.internalError)
	assert.Equal(t, 0, errorsStub.badRequest)
	require.Len(t, dispatch.emitCalls, 1)
	got := mustRoomRef(t, dispatch.emitCalls[0].payload)
	assert.Equal(t, event.CallNotFound, got.Event)
	assert.Equal(t, testCallRoomID, got.Data.CallRoomID)
	assert.Empty(t, dispatch.deviceCalls)
}

func TestMuteToggle_FanOutExcludesSender(t *testing.T) {
	state := &stubCallState{members: []call.CallMember{
		{UserID: otherUserID, DeviceID: otherDeviceID},
		{UserID: "user-3", DeviceID: "device-3"},
		{UserID: testUserID, DeviceID: testDeviceID},
	}}
	dispatch := &stubDispatcher{}
	media := &stubMedia{
		mute: func(context.Context, *mediapb.MuteProducerRequest) (*mediapb.MuteProducerResponse, error) {
			return &mediapb.MuteProducerResponse{Success: true}, nil
		},
	}
	h := newTestHandler(state, media, dispatch)

	err := h.handle(context.Background(), testSocketID, []any{map[string]any{
		"callRoomId": testCallRoomID,
		"producerId": testProducerID,
		"muted":      true,
		"kind":       "audio",
	}})
	require.NoError(t, err)
	assert.Equal(t, testDeviceID, state.lastExclude)
	require.Len(t, dispatch.deviceCalls, 2)
	got := map[string]string{}
	for _, c := range dispatch.deviceCalls {
		got[c.deviceID] = c.userID
		notify := mustNotify(t, c.payload)
		assert.Equal(t, testDeviceID, notify.Data.DeviceID)
		assert.NotEqual(t, testDeviceID, c.deviceID)
	}
	assert.Equal(t, otherUserID, got[otherDeviceID])
	assert.Equal(t, "user-3", got["device-3"])
	_, senderGotCopy := got[testDeviceID]
	assert.False(t, senderGotCopy)
}

func newTestHandler(state *stubCallState, media *stubMedia, dispatch *stubDispatcher) *Handler {
	return NewHandler(
		callmutetogglevalidator.NewService(),
		&stubSessions{session: socketsession.UserSessionData{UserID: testUserID, DeviceID: testDeviceID}},
		state,
		media,
		dispatch,
		&stubErrors{},
	)
}

func mustAck(t *testing.T, payload any) domainresponse.ResponsePayload[call.MuteToggleAckData] {
	t.Helper()
	got, ok := payload.(domainresponse.ResponsePayload[call.MuteToggleAckData])
	require.True(t, ok)
	return got
}

func mustNotify(t *testing.T, payload any) domainresponse.ResponsePayload[call.MuteNotifyData] {
	t.Helper()
	got, ok := payload.(domainresponse.ResponsePayload[call.MuteNotifyData])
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
	requireMemberErr error
	members          []call.CallMember
	lastExclude      string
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
	return nil
}
func (s *stubCallState) RequireCallMember(context.Context, string, string) (call.CallSignalingData, error) {
	if s.requireMemberErr != nil {
		return call.CallSignalingData{}, s.requireMemberErr
	}
	return call.CallSignalingData{}, nil
}
func (s *stubCallState) AddCallMember(context.Context, string, string, string) error {
	return nil
}
func (s *stubCallState) ClaimDirectAccept(context.Context, string, string, string, string) (call.DirectAcceptClaim, error) {
	return call.DirectAcceptClaimed, nil
}
func (s *stubCallState) RemoveCallMember(context.Context, string, string) error {
	return nil
}
func (s *stubCallState) ListCallMembers(_ context.Context, _, excludeDeviceID string) ([]call.CallMember, error) {
	s.lastExclude = excludeDeviceID
	out := make([]call.CallMember, 0, len(s.members))
	for _, m := range s.members {
		if excludeDeviceID != "" && m.DeviceID == excludeDeviceID {
			continue
		}
		out = append(out, m)
	}
	return out, nil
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
	badRequest    int
	internalError int
}

func (e *stubErrors) EmitBadRequest(context.Context, string) error {
	e.badRequest++
	return nil
}
func (e *stubErrors) EmitInternalError(context.Context, string) error {
	e.internalError++
	return nil
}
func (*stubErrors) EmitNotFound(context.Context, string) error           { return nil }
func (*stubErrors) EmitAccessDenied(context.Context, string) error       { return nil }
func (*stubErrors) EmitAccessTokenExpired(context.Context, string) error { return nil }

type stubMedia struct {
	mu          sync.Mutex
	muteCalls   int
	unmuteCalls int
	mute        func(context.Context, *mediapb.MuteProducerRequest) (*mediapb.MuteProducerResponse, error)
	unmute      func(context.Context, *mediapb.UnmuteProducerRequest) (*mediapb.UnmuteProducerResponse, error)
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
func (m *stubMedia) RestartIce(context.Context, *mediapb.RestartIceRequest) (*mediapb.RestartIceResponse, error) {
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
func (m *stubMedia) MuteProducer(ctx context.Context, req *mediapb.MuteProducerRequest) (*mediapb.MuteProducerResponse, error) {
	m.mu.Lock()
	m.muteCalls++
	m.mu.Unlock()
	if m.mute != nil {
		return m.mute(ctx, req)
	}
	return nil, errors.New("unexpected MuteProducer")
}
func (m *stubMedia) UnmuteProducer(ctx context.Context, req *mediapb.UnmuteProducerRequest) (*mediapb.UnmuteProducerResponse, error) {
	m.mu.Lock()
	m.unmuteCalls++
	m.mu.Unlock()
	if m.unmute != nil {
		return m.unmute(ctx, req)
	}
	return nil, errors.New("unexpected UnmuteProducer")
}
func (m *stubMedia) CoturnConfig(context.Context, *mediapb.CoturnConfigRequest) (*mediapb.CoturnConfigResponse, error) {
	return nil, errors.New("unexpected CoturnConfig")
}
