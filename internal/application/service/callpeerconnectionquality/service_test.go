package callpeerconnectionquality_test

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"socket-gateway-service/internal/application/service/callpeerconnectionquality"
	"socket-gateway-service/internal/domain/call"
	"socket-gateway-service/internal/domain/event"
	domainresponse "socket-gateway-service/internal/domain/response"
	"socket-gateway-service/internal/domain/routing"
)

const (
	testRoomID     = "room-123"
	testDeviceID   = "device-poor"
	testOtherUser  = "user-other"
	testOtherDev   = "device-other"
	testOtherUser2 = "user-other-2"
	testOtherDev2  = "device-other-2"
)

func TestFanOut_Degraded_RoutesPoorToOtherMembers(t *testing.T) {
	state := &stubCallState{members: []call.CallMember{
		{UserID: testOtherUser, DeviceID: testOtherDev},
		{UserID: testOtherUser2, DeviceID: testOtherDev2},
	}}
	dispatch := &stubDispatch{}
	svc := callpeerconnectionquality.NewService(state, dispatch)

	require.NotPanics(t, func() {
		svc.FanOut(context.Background(), testRoomID, testDeviceID, call.PeerConnectionQualityPoor)
	})

	assert.Equal(t, 1, state.listCalls)
	assert.Equal(t, testRoomID, state.lastRoomID)
	assert.Equal(t, testDeviceID, state.lastExclude)
	require.Len(t, dispatch.calls, 2)
	assert.Equal(t, [2]string{testOtherUser, testOtherDev}, dispatch.calls[0].target)
	assert.Equal(t, [2]string{testOtherUser2, testOtherDev2}, dispatch.calls[1].target)

	got := mustQuality(t, dispatch.calls[0].payload)
	assert.Equal(t, event.CallPeerConnectionQuality, got.Event)
	assert.Equal(t, domainresponse.StatusSuccess, got.Status)
	assert.Equal(t, testRoomID, got.Data.CallRoomID)
	assert.Equal(t, testDeviceID, got.Data.DeviceID)
	assert.Equal(t, call.PeerConnectionQualityPoor, got.Data.Status)
}

func TestFanOut_Recovered_RoutesGoodToOtherMembers(t *testing.T) {
	state := &stubCallState{members: []call.CallMember{
		{UserID: testOtherUser, DeviceID: testOtherDev},
	}}
	dispatch := &stubDispatch{}
	svc := callpeerconnectionquality.NewService(state, dispatch)

	svc.FanOut(context.Background(), testRoomID, testDeviceID, call.PeerConnectionQualityGood)

	require.Len(t, dispatch.calls, 1)
	got := mustQuality(t, dispatch.calls[0].payload)
	assert.Equal(t, call.PeerConnectionQualityGood, got.Data.Status)
	assert.Equal(t, testRoomID, got.Data.CallRoomID)
	assert.Equal(t, testDeviceID, got.Data.DeviceID)
}

func TestFanOut_EmptyRoomOrDevice_NoEmit(t *testing.T) {
	cases := []struct {
		name     string
		roomID   string
		deviceID string
	}{
		{"empty_room", "", testDeviceID},
		{"whitespace_room", "   ", testDeviceID},
		{"empty_device", testRoomID, ""},
		{"whitespace_device", testRoomID, "  "},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			state := &stubCallState{panicOnList: true}
			dispatch := &stubDispatch{}
			svc := callpeerconnectionquality.NewService(state, dispatch)

			require.NotPanics(t, func() {
				svc.FanOut(context.Background(), tc.roomID, tc.deviceID, call.PeerConnectionQualityPoor)
			})
			assert.Empty(t, dispatch.calls)
			assert.Equal(t, 0, state.listCalls)
		})
	}
}

func TestFanOut_ListCallMembersError_NoEmit(t *testing.T) {
	state := &stubCallState{listErr: errors.New("redis: expired")}
	dispatch := &stubDispatch{}
	svc := callpeerconnectionquality.NewService(state, dispatch)

	require.NotPanics(t, func() {
		svc.FanOut(context.Background(), testRoomID, testDeviceID, call.PeerConnectionQualityPoor)
	})
	assert.Equal(t, 1, state.listCalls)
	assert.Empty(t, dispatch.calls)
}

func TestFanOut_SoleMember_NoEmit(t *testing.T) {
	state := &stubCallState{members: nil}
	dispatch := &stubDispatch{}
	svc := callpeerconnectionquality.NewService(state, dispatch)

	svc.FanOut(context.Background(), testRoomID, testDeviceID, call.PeerConnectionQualityPoor)
	assert.Equal(t, 1, state.listCalls)
	assert.Empty(t, dispatch.calls)
}

func mustQuality(t *testing.T, payload any) domainresponse.ResponsePayload[call.PeerConnectionQualityData] {
	t.Helper()
	got, ok := payload.(domainresponse.ResponsePayload[call.PeerConnectionQualityData])
	require.True(t, ok)
	return got
}

type stubCallState struct {
	members     []call.CallMember
	listErr     error
	listCalls   int
	lastRoomID  string
	lastExclude string
	panicOnList bool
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
	return call.CallSignalingData{}, nil
}
func (s *stubCallState) AddCallMember(context.Context, string, string, string) error { return nil }
func (s *stubCallState) RemoveCallMember(context.Context, string, string) error      { return nil }
func (s *stubCallState) ClaimDirectAccept(context.Context, string, string, string, string) (call.DirectAcceptClaim, error) {
	return call.DirectAcceptClaimed, nil
}
func (s *stubCallState) ListCallMembers(_ context.Context, callRoomID, excludeDeviceID string) ([]call.CallMember, error) {
	if s.panicOnList {
		panic("ListCallMembers must not be called")
	}
	s.listCalls++
	s.lastRoomID = callRoomID
	s.lastExclude = excludeDeviceID
	if s.listErr != nil {
		return nil, s.listErr
	}
	return s.members, nil
}

type deviceCall struct {
	target  [2]string
	payload any
}

type stubDispatch struct {
	calls []deviceCall
}

func (d *stubDispatch) EmitLocal(context.Context, string, any) error { return nil }
func (d *stubDispatch) RouteToUser(context.Context, string, any) error {
	return nil
}
func (d *stubDispatch) RouteToUsers(context.Context, []string, any) error { return nil }
func (d *stubDispatch) RouteToDevice(_ context.Context, userID, deviceID string, payload any) error {
	d.calls = append(d.calls, deviceCall{target: [2]string{userID, deviceID}, payload: payload})
	return nil
}
func (d *stubDispatch) Route(context.Context, routing.OutboundMessage) (routing.DeliveryOutcome, error) {
	return routing.DeliveryOutcome{}, nil
}
