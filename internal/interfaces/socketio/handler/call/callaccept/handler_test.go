package callaccept

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"socket-gateway-service/internal/application/socketsession"
	"socket-gateway-service/internal/domain/call"
	"socket-gateway-service/internal/domain/event"
	domainresponse "socket-gateway-service/internal/domain/response"
	"socket-gateway-service/internal/domain/routing"
	mediapb "socket-gateway-service/internal/infrastructure/grpc/gen/media/v1"
)

const (
	testSocketID     = "sock-b-mobile"
	testCallerID     = "user-a"
	testCalleeID     = "user-b"
	testCallerDevice = "a-device"
	testMobileDevice = "b-mobile"
	testWebDevice    = "b-web"
	testCallRoomID   = "room-1"
)

func TestAccept_DirectFirstDevice_NotifiesOtherEnvelopeDevices(t *testing.T) {
	state := newDirectCallState()
	dispatch := &stubDispatcher{}
	media := okCoturn()
	h := newTestHandler(state, media, dispatch, testMobileDevice)

	err := h.handle(context.Background(), testSocketID, []any{map[string]any{"callRoomId": testCallRoomID}})
	require.NoError(t, err)

	assert.Equal(t, 1, media.coturnCalls)
	assert.Equal(t, 1, state.updateStatusCalls)
	assert.Equal(t, 1, state.addMemberCalls)
	assert.Equal(t, testCallerDevice, state.lastExclude)
	assert.Equal(t, testMobileDevice, state.addedDeviceID)
	assert.Equal(t, testCalleeID, state.addedUserID)

	require.Len(t, dispatch.emitCalls, 1)
	accepted := mustAccepted(t, dispatch.emitCalls[0].payload)
	assert.Equal(t, event.CallAccepted, accepted.Event)
	assert.Equal(t, domainresponse.StatusSuccess, accepted.Status)
	assert.Equal(t, testCallRoomID, accepted.Data.CallRoomID)
	assert.Equal(t, "cipher-mobile", accepted.Data.Ciphertext)
	assert.Equal(t, testCallerDevice, accepted.Data.CallerDeviceID)

	require.Len(t, dispatch.deviceCalls, 2)
	assert.Equal(t, testCallerID, dispatch.deviceCalls[0].userID)
	assert.Equal(t, testCallerDevice, dispatch.deviceCalls[0].deviceID)
	callerAccepted := mustAccepted(t, dispatch.deviceCalls[0].payload)
	assert.Equal(t, event.CallAccepted, callerAccepted.Event)
	assert.Empty(t, callerAccepted.Data.Ciphertext)

	assert.Equal(t, testCalleeID, dispatch.deviceCalls[1].userID)
	assert.Equal(t, testWebDevice, dispatch.deviceCalls[1].deviceID)
	sibling := mustRoomRef(t, dispatch.deviceCalls[1].payload)
	assert.Equal(t, event.CallAcceptedByAnotherDevice, sibling.Event)
	assert.Equal(t, domainresponse.StatusSuccess, sibling.Status)
	assert.Equal(t, testCallRoomID, sibling.Data.CallRoomID)
}

func TestAccept_DirectSameDeviceRetry_NoStateChange(t *testing.T) {
	state := newDirectCallState()
	state.members = []call.CallMember{{UserID: testCalleeID, DeviceID: testMobileDevice}}
	dispatch := &stubDispatcher{}
	media := okCoturn()
	h := newTestHandler(state, media, dispatch, testMobileDevice)

	err := h.handle(context.Background(), testSocketID, []any{map[string]any{"callRoomId": testCallRoomID}})
	require.NoError(t, err)

	assert.Equal(t, 0, media.coturnCalls)
	assert.Equal(t, 0, state.updateStatusCalls)
	assert.Equal(t, 0, state.addMemberCalls)
	assert.Equal(t, testCallerDevice, state.lastExclude)
	assert.Empty(t, dispatch.deviceCalls)
	require.Len(t, dispatch.emitCalls, 1)
	got := mustRoomRef(t, dispatch.emitCalls[0].payload)
	assert.Equal(t, event.CallAlreadyAcceptedByThisDevice, got.Event)
	assert.Equal(t, domainresponse.StatusSuccess, got.Status)
	assert.Equal(t, testCallRoomID, got.Data.CallRoomID)
}

func TestAccept_DirectOtherDeviceAlreadyAccepted_EmitsAlreadyAccepted(t *testing.T) {
	state := newDirectCallState()
	state.members = []call.CallMember{{UserID: testCalleeID, DeviceID: testMobileDevice}}
	dispatch := &stubDispatcher{}
	media := okCoturn()
	h := newTestHandler(state, media, dispatch, testWebDevice)

	err := h.handle(context.Background(), testSocketID, []any{map[string]any{"callRoomId": testCallRoomID}})
	require.NoError(t, err)

	assert.Equal(t, 0, media.coturnCalls)
	assert.Equal(t, 0, state.updateStatusCalls)
	assert.Equal(t, 0, state.addMemberCalls)
	assert.Empty(t, dispatch.deviceCalls)
	require.Len(t, dispatch.emitCalls, 1)
	got := mustRoomRef(t, dispatch.emitCalls[0].payload)
	assert.Equal(t, event.CallAlreadyAccepted, got.Event)
	assert.Equal(t, domainresponse.StatusSuccess, got.Status)
	assert.Equal(t, testCallRoomID, got.Data.CallRoomID)
}

func TestAccept_DirectSingleEnvelope_NoSiblingNotify(t *testing.T) {
	state := newDirectCallState()
	state.data.Envelopes = []call.CallStartEnvelope{
		{ReceiverDeviceID: testMobileDevice, Ciphertext: "cipher-mobile"},
	}
	dispatch := &stubDispatcher{}
	h := newTestHandler(state, okCoturn(), dispatch, testMobileDevice)

	require.NoError(t, h.handle(context.Background(), testSocketID, []any{map[string]any{"callRoomId": testCallRoomID}}))
	require.Len(t, dispatch.deviceCalls, 1)
	assert.Equal(t, testCallerID, dispatch.deviceCalls[0].userID)
	assert.Equal(t, event.CallAccepted, mustAccepted(t, dispatch.deviceCalls[0].payload).Event)
}

func TestAccept_GroupSkipsSingleDeviceGate(t *testing.T) {
	state := newDirectCallState()
	state.data.ChatType = call.ChatTypeGroup
	state.members = []call.CallMember{{UserID: "other-receiver", DeviceID: "other-device"}}
	dispatch := &stubDispatcher{}
	media := okCoturn()
	h := newTestHandler(state, media, dispatch, testMobileDevice)

	require.NoError(t, h.handle(context.Background(), testSocketID, []any{map[string]any{"callRoomId": testCallRoomID}}))

	assert.Equal(t, 0, state.listCalls)
	assert.Equal(t, 1, media.coturnCalls)
	assert.Equal(t, 1, state.addMemberCalls)
	require.Len(t, dispatch.emitCalls, 1)
	assert.Equal(t, event.CallAccepted, mustAccepted(t, dispatch.emitCalls[0].payload).Event)
	require.Len(t, dispatch.deviceCalls, 1)
	assert.Equal(t, event.CallAccepted, mustAccepted(t, dispatch.deviceCalls[0].payload).Event)
}

func TestAccept_ListCallMembersError_NoAccept(t *testing.T) {
	state := newDirectCallState()
	state.listErr = errors.New("cache down")
	media := okCoturn()
	h := newTestHandler(state, media, &stubDispatcher{}, testMobileDevice)

	err := h.handle(context.Background(), testSocketID, []any{map[string]any{"callRoomId": testCallRoomID}})
	require.Error(t, err)
	assert.Equal(t, 0, media.coturnCalls)
	assert.Equal(t, 0, state.updateStatusCalls)
	assert.Equal(t, 0, state.addMemberCalls)
}

func TestAccept_SiblingNotifyFailure_DoesNotFailAccept(t *testing.T) {
	state := newDirectCallState()
	dispatch := &stubDispatcher{deviceErr: errors.New("route failed")}
	// Fail only sibling routes: first RouteToDevice is the caller CallAccepted.
	dispatch.deviceErrAfter = 1
	h := newTestHandler(state, okCoturn(), dispatch, testMobileDevice)

	require.NoError(t, h.handle(context.Background(), testSocketID, []any{map[string]any{"callRoomId": testCallRoomID}}))
	assert.Equal(t, 1, state.addMemberCalls)
	require.Len(t, dispatch.emitCalls, 1)
	assert.Equal(t, event.CallAccepted, mustAccepted(t, dispatch.emitCalls[0].payload).Event)
}

func TestAccept_RequireCallFails_NotFound(t *testing.T) {
	state := newDirectCallState()
	state.requireErr = call.ErrCallNotFound
	dispatch := &stubDispatcher{}
	media := okCoturn()
	h := newTestHandler(state, media, dispatch, testMobileDevice)

	require.NoError(t, h.handle(context.Background(), testSocketID, []any{map[string]any{"callRoomId": testCallRoomID}}))
	assert.Equal(t, 0, state.listCalls)
	assert.Equal(t, 0, media.coturnCalls)
	got := mustRoomRef(t, dispatch.emitCalls[0].payload)
	assert.Equal(t, event.CallNotFound, got.Event)
}

func newDirectCallState() *stubCallState {
	return &stubCallState{
		data: call.CallSignalingData{
			CallerID:       testCallerID,
			CallerDeviceID: testCallerDevice,
			CalleeID:       testCalleeID,
			CallType:       call.CallTypeVoice,
			ChatType:       call.ChatTypeDirect,
			Status:         call.CallStatusPending,
			Envelopes: []call.CallStartEnvelope{
				{ReceiverDeviceID: testMobileDevice, Ciphertext: "cipher-mobile"},
				{ReceiverDeviceID: testWebDevice, Ciphertext: "cipher-web"},
			},
		},
	}
}

func newTestHandler(state *stubCallState, media *stubMedia, dispatch *stubDispatcher, deviceID string) *Handler {
	return NewHandler(
		&stubValidator{},
		&stubSessions{session: socketsession.UserSessionData{UserID: testCalleeID, DeviceID: deviceID}},
		state,
		media,
		dispatch,
		&stubErrors{},
	)
}

func okCoturn() *stubMedia {
	return &stubMedia{
		coturn: func(context.Context, *mediapb.CoturnConfigRequest) (*mediapb.CoturnConfigResponse, error) {
			return &mediapb.CoturnConfigResponse{
				Username: "u",
				Password: "p",
				Urls:     `["turn:example"]`,
			}, nil
		},
	}
}

func mustAccepted(t *testing.T, payload any) domainresponse.ResponsePayload[call.CallAcceptedData] {
	t.Helper()
	got, ok := payload.(domainresponse.ResponsePayload[call.CallAcceptedData])
	require.True(t, ok)
	return got
}

func mustRoomRef(t *testing.T, payload any) domainresponse.ResponsePayload[call.CallRoomRef] {
	t.Helper()
	got, ok := payload.(domainresponse.ResponsePayload[call.CallRoomRef])
	require.True(t, ok)
	return got
}

type stubValidator struct{}

func (*stubValidator) Validate(call.AcceptCallPayload) error { return nil }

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
	data              call.CallSignalingData
	members           []call.CallMember
	requireErr        error
	listErr           error
	listCalls         int
	lastExclude       string
	updateStatusCalls int
	addMemberCalls    int
	addedDeviceID     string
	addedUserID       string
}

func (s *stubCallState) CreateCall(context.Context, string, call.CallSignalingData) error {
	return nil
}
func (s *stubCallState) GetCall(context.Context, string) (call.CallSignalingData, bool, error) {
	return call.CallSignalingData{}, false, nil
}
func (s *stubCallState) RequireCall(context.Context, string) (call.CallSignalingData, error) {
	if s.requireErr != nil {
		return call.CallSignalingData{}, s.requireErr
	}
	return s.data, nil
}
func (s *stubCallState) UpdateCallStatus(context.Context, string, call.CallStatus) error {
	s.updateStatusCalls++
	return nil
}
func (s *stubCallState) RequireCallMember(context.Context, string, string) (call.CallSignalingData, error) {
	return call.CallSignalingData{}, nil
}
func (s *stubCallState) AddCallMember(_ context.Context, _, deviceID, userID string) error {
	s.addMemberCalls++
	s.addedDeviceID = deviceID
	s.addedUserID = userID
	return nil
}
func (s *stubCallState) RemoveCallMember(context.Context, string, string) error { return nil }
func (s *stubCallState) ListCallMembers(_ context.Context, _, excludeDeviceID string) ([]call.CallMember, error) {
	s.listCalls++
	s.lastExclude = excludeDeviceID
	if s.listErr != nil {
		return nil, s.listErr
	}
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
	deviceErr      error
	deviceErrAfter int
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
	n := len(d.deviceCalls)
	d.deviceCalls = append(d.deviceCalls, struct {
		userID   string
		deviceID string
		payload  any
	}{userID, deviceID, payload})
	errAfter := d.deviceErrAfter
	err := d.deviceErr
	d.mu.Unlock()
	if err != nil && n >= errAfter {
		return err
	}
	return nil
}
func (d *stubDispatcher) Route(context.Context, routing.OutboundMessage) (routing.DeliveryOutcome, error) {
	return routing.DeliveryOutcome{}, nil
}

type stubErrors struct{}

func (*stubErrors) EmitBadRequest(context.Context, string) error    { return nil }
func (*stubErrors) EmitInternalError(context.Context, string) error { return nil }
func (*stubErrors) EmitNotFound(context.Context, string) error      { return nil }
func (*stubErrors) EmitAccessDenied(context.Context, string) error  { return nil }
func (*stubErrors) EmitAccessTokenExpired(context.Context, string) error {
	return nil
}

type stubMedia struct {
	mu          sync.Mutex
	coturnCalls int
	coturn      func(context.Context, *mediapb.CoturnConfigRequest) (*mediapb.CoturnConfigResponse, error)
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
func (m *stubMedia) MuteProducer(context.Context, *mediapb.MuteProducerRequest) (*mediapb.MuteProducerResponse, error) {
	return nil, errors.New("unexpected MuteProducer")
}
func (m *stubMedia) UnmuteProducer(context.Context, *mediapb.UnmuteProducerRequest) (*mediapb.UnmuteProducerResponse, error) {
	return nil, errors.New("unexpected UnmuteProducer")
}
func (m *stubMedia) CoturnConfig(ctx context.Context, req *mediapb.CoturnConfigRequest) (*mediapb.CoturnConfigResponse, error) {
	m.mu.Lock()
	m.coturnCalls++
	m.mu.Unlock()
	if m.coturn != nil {
		return m.coturn(ctx, req)
	}
	return nil, errors.New("unexpected CoturnConfig")
}
