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
	assert.Equal(t, 1, state.claimCalls)
	assert.Equal(t, testCallerDevice, state.claimCaller)
	assert.Equal(t, 0, state.addMemberCalls, "the claim already recorded the direct accept")
	assert.Equal(t, []string{testMobileDevice}, state.memberDeviceIDs())
	assert.Empty(t, state.removedDeviceIDs)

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
	assert.Equal(t, testCallerDevice, state.claimCaller)
	assert.Empty(t, state.removedDeviceIDs)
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

	assert.Equal(t, 0, state.claimCalls)
	assert.Equal(t, 1, media.coturnCalls)
	assert.Equal(t, 1, state.addMemberCalls)
	require.Len(t, dispatch.emitCalls, 1)
	assert.Equal(t, event.CallAccepted, mustAccepted(t, dispatch.emitCalls[0].payload).Event)
	require.Len(t, dispatch.deviceCalls, 1)
	assert.Equal(t, event.CallAccepted, mustAccepted(t, dispatch.deviceCalls[0].payload).Event)
}

func TestAccept_ClaimError_NoAccept(t *testing.T) {
	state := newDirectCallState()
	state.claimErr = errors.New("cache down")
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
	assert.Equal(t, []string{testMobileDevice}, state.memberDeviceIDs())
	assert.Empty(t, state.removedDeviceIDs)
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
	assert.Equal(t, 0, state.claimCalls)
	assert.Equal(t, 0, media.coturnCalls)
	got := mustRoomRef(t, dispatch.emitCalls[0].payload)
	assert.Equal(t, event.CallNotFound, got.Event)
}

func TestAccept_DirectCoturnFailure_ReleasesClaimSoRetryWins(t *testing.T) {
	state := newDirectCallState()
	media := &stubMedia{coturn: func(context.Context, *mediapb.CoturnConfigRequest) (*mediapb.CoturnConfigResponse, error) {
		return nil, errors.New("media down")
	}}
	dispatch := &stubDispatcher{}
	h := newTestHandler(state, media, dispatch, testMobileDevice)
	args := []any{map[string]any{"callRoomId": testCallRoomID}}

	require.Error(t, h.handle(context.Background(), testSocketID, args))
	assert.Equal(t, []string{testMobileDevice}, state.removedDeviceIDs)
	assert.Empty(t, state.memberDeviceIDs())
	assert.Empty(t, dispatch.emitCalls)
	assert.Empty(t, dispatch.deviceCalls)

	media.coturn = okCoturn().coturn
	require.NoError(t, h.handle(context.Background(), testSocketID, args))
	require.Len(t, dispatch.emitCalls, 1)
	assert.Equal(t, event.CallAccepted, mustAccepted(t, dispatch.emitCalls[0].payload).Event)
	assert.Equal(t, []string{testMobileDevice}, state.memberDeviceIDs())
}

// Both devices pass RequireCall and the status gate; the media RPC
// stalls so both are in flight at once. Exactly one may accept.
func TestAccept_DirectConcurrentDevices_ExactlyOneWins(t *testing.T) {
	state := newDirectCallState()
	release := make(chan struct{})
	slowCoturn := func(ctx context.Context, req *mediapb.CoturnConfigRequest) (*mediapb.CoturnConfigResponse, error) {
		<-release
		return okCoturn().coturn(ctx, req)
	}
	mobileDispatch, webDispatch := &stubDispatcher{}, &stubDispatcher{}
	mobile := newTestHandler(state, &stubMedia{coturn: slowCoturn}, mobileDispatch, testMobileDevice)
	web := newTestHandler(state, &stubMedia{coturn: slowCoturn}, webDispatch, testWebDevice)
	args := []any{map[string]any{"callRoomId": testCallRoomID}}

	var wg sync.WaitGroup
	for _, h := range []*Handler{mobile, web} {
		wg.Add(1)
		go func() {
			defer wg.Done()
			assert.NoError(t, h.handle(context.Background(), testSocketID, args))
		}()
	}
	require.Eventually(t, func() bool {
		state.mu.Lock()
		defer state.mu.Unlock()
		return state.claimCalls == 2
	}, time.Second, time.Millisecond)
	close(release)
	wg.Wait()

	var accepted, rejected int
	for _, d := range []*stubDispatcher{mobileDispatch, webDispatch} {
		require.Len(t, d.emitCalls, 1)
		switch ev := d.emitCalls[0].payload.(type) {
		case domainresponse.ResponsePayload[call.CallAcceptedData]:
			assert.Equal(t, event.CallAccepted, ev.Event)
			accepted++
		case domainresponse.ResponsePayload[call.CallRoomRef]:
			assert.Equal(t, event.CallAlreadyAccepted, ev.Event)
			rejected++
		}
	}
	assert.Equal(t, 1, accepted)
	assert.Equal(t, 1, rejected)
	assert.Len(t, state.memberDeviceIDs(), 1)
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
	mu                sync.Mutex
	data              call.CallSignalingData
	members           []call.CallMember
	requireErr        error
	claimErr          error
	claimCalls        int
	claimCaller       string
	updateStatusCalls int
	addMemberCalls    int
	addedDeviceID     string
	addedUserID       string
	removedDeviceIDs  []string
}

// ClaimDirectAccept mirrors the Lua script's rules under a mutex.
func (s *stubCallState) ClaimDirectAccept(_ context.Context, _, callerDeviceID, deviceID, userID string) (call.DirectAcceptClaim, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.claimCalls++
	s.claimCaller = callerDeviceID
	if s.claimErr != nil {
		return 0, s.claimErr
	}
	other := false
	for _, m := range s.members {
		if m.DeviceID == "" || m.UserID == "" || m.DeviceID == callerDeviceID {
			continue
		}
		if m.DeviceID == deviceID {
			return call.DirectAcceptAlreadyThisDevice, nil
		}
		other = true
	}
	if other {
		return call.DirectAcceptAlreadyOtherDevice, nil
	}
	s.members = append(s.members, call.CallMember{UserID: userID, DeviceID: deviceID})
	return call.DirectAcceptClaimed, nil
}

func (s *stubCallState) memberDeviceIDs() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]string, 0, len(s.members))
	for _, m := range s.members {
		out = append(out, m.DeviceID)
	}
	return out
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
	s.mu.Lock()
	s.updateStatusCalls++
	s.mu.Unlock()
	return nil
}
func (s *stubCallState) RequireCallMember(context.Context, string, string) (call.CallSignalingData, error) {
	return call.CallSignalingData{}, nil
}
func (s *stubCallState) AddCallMember(_ context.Context, _, deviceID, userID string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.addMemberCalls++
	s.addedDeviceID = deviceID
	s.addedUserID = userID
	return nil
}
func (s *stubCallState) RemoveCallMember(_ context.Context, _, deviceID string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.removedDeviceIDs = append(s.removedDeviceIDs, deviceID)
	kept := s.members[:0]
	for _, m := range s.members {
		if m.DeviceID != deviceID {
			kept = append(kept, m)
		}
	}
	s.members = kept
	return nil
}
func (s *stubCallState) ListCallMembers(context.Context, string, string) ([]call.CallMember, error) {
	return nil, errors.New("unexpected ListCallMembers")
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
