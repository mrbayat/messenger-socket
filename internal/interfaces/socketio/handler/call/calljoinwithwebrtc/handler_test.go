package calljoinwithwebrtc

import (
	"context"
	"encoding/json"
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
	testSocketID   = "sock-1"
	testUserID     = "user-1"
	testDeviceID   = "device-1"
	testCallRoomID = "room-1"
)

func TestJoinWithWebRTC_Success(t *testing.T) {
	media := &stubMedia{
		createRoom: func(_ context.Context, req *mediapb.CreateRoomRequest) (*mediapb.CreateRoomResponse, error) {
			assert.Equal(t, testCallRoomID, req.RoomId)
			assert.Equal(t, testDeviceID, req.DeviceId)
			return &mediapb.CreateRoomResponse{RouterRtpCapabilities: `{"codecs":[]}`}, nil
		},
		createTransport: func(_ context.Context, req *mediapb.CreateWebRtcTransportRequest) (*mediapb.CreateWebRtcTransportResponse, error) {
			return &mediapb.CreateWebRtcTransportResponse{
				Id:             "t-" + req.Direction,
				Direction:      req.Direction,
				IceParameters:  `{"ice":"` + req.Direction + `"}`,
				IceCandidates:  `[]`,
				DtlsParameters: `{"dtls":"` + req.Direction + `"}`,
			}, nil
		},
		getProducers: func(context.Context, *mediapb.GetProducersRequest) (*mediapb.GetProducersResponse, error) {
			return &mediapb.GetProducersResponse{Producers: nil}, nil
		},
	}
	dispatch := &stubDispatcher{}
	h := newTestHandler(media, dispatch, nil)

	err := h.handle(context.Background(), testSocketID, []any{map[string]any{"callRoomId": testCallRoomID}})
	require.NoError(t, err)
	assert.Equal(t, 1, media.createRoomCalls)
	assert.Equal(t, 2, media.createTransportCalls)
	assert.Equal(t, 1, media.getProducersCalls)
	assert.Equal(t, 0, media.leaveRoomCalls)
	require.Len(t, dispatch.emitCalls, 1)
	assert.Equal(t, testSocketID, dispatch.emitCalls[0].socketID)

	ack := mustAck(t, dispatch.emitCalls[0].payload)
	assert.Equal(t, event.CallJoinWithWebRTCAck, ack.Event)
	assert.Equal(t, domainresponse.StatusSuccess, ack.Status)
	assert.Equal(t, testCallRoomID, ack.Data.CallRoomID)
	assert.Equal(t, `{"codecs":[]}`, ack.Data.RouterRtpCapabilities)
	assert.Equal(t, "t-send", ack.Data.SendTransport.ID)
	assert.Equal(t, "t-recv", ack.Data.RecvTransport.ID)
	assert.Equal(t, `{"ice":"send"}`, ack.Data.SendTransport.IceParameters)
	assert.Equal(t, `{"dtls":"recv"}`, ack.Data.RecvTransport.DtlsParameters)
	require.NotNil(t, ack.Data.ExistingProducers)
	assert.Empty(t, ack.Data.ExistingProducers)
	raw, err := json.Marshal(ack.Data)
	require.NoError(t, err)
	assert.Contains(t, string(raw), `"existingProducers":[]`)
}

func TestJoinWithWebRTC_JoinFails(t *testing.T) {
	media := &stubMedia{
		createRoom: func(context.Context, *mediapb.CreateRoomRequest) (*mediapb.CreateRoomResponse, error) {
			return nil, errors.New("grpc create room")
		},
	}
	h := newTestHandler(media, &stubDispatcher{}, nil)

	err := h.handle(context.Background(), testSocketID, []any{map[string]any{"callRoomId": testCallRoomID}})
	require.Error(t, err)
	assert.Equal(t, 1, media.createRoomCalls)
	assert.Equal(t, 0, media.createTransportCalls)
	assert.Equal(t, 0, media.leaveRoomCalls)
}

func TestJoinWithWebRTC_SendTransportFails(t *testing.T) {
	media := &stubMedia{
		createRoom: okCreateRoom,
		createTransport: func(_ context.Context, req *mediapb.CreateWebRtcTransportRequest) (*mediapb.CreateWebRtcTransportResponse, error) {
			if req.Direction == string(call.CallDirectionSend) {
				return nil, errors.New("send failed")
			}
			return okTransport(req.Direction), nil
		},
	}
	h := newTestHandler(media, &stubDispatcher{}, nil)

	err := h.handle(context.Background(), testSocketID, []any{map[string]any{"callRoomId": testCallRoomID}})
	require.Error(t, err)
	assert.ErrorContains(t, err, "send transport")
	assert.Equal(t, 1, media.leaveRoomCalls)
	assert.Equal(t, testCallRoomID, media.lastLeave.RoomId)
	assert.Equal(t, testDeviceID, media.lastLeave.DeviceId)
}

func TestJoinWithWebRTC_RecvTransportFails(t *testing.T) {
	media := &stubMedia{
		createRoom: okCreateRoom,
		createTransport: func(_ context.Context, req *mediapb.CreateWebRtcTransportRequest) (*mediapb.CreateWebRtcTransportResponse, error) {
			if req.Direction == string(call.CallDirectionRecv) {
				return nil, errors.New("recv failed")
			}
			return okTransport(req.Direction), nil
		},
	}
	h := newTestHandler(media, &stubDispatcher{}, nil)

	err := h.handle(context.Background(), testSocketID, []any{map[string]any{"callRoomId": testCallRoomID}})
	require.Error(t, err)
	assert.ErrorContains(t, err, "recv transport")
	assert.Equal(t, 1, media.leaveRoomCalls)
}

func TestJoinWithWebRTC_GetProducersFails_NonFatal(t *testing.T) {
	media := &stubMedia{
		createRoom:      okCreateRoom,
		createTransport: okCreateTransport,
		getProducers: func(context.Context, *mediapb.GetProducersRequest) (*mediapb.GetProducersResponse, error) {
			return nil, errors.New("producers down")
		},
	}
	dispatch := &stubDispatcher{}
	h := newTestHandler(media, dispatch, nil)

	err := h.handle(context.Background(), testSocketID, []any{map[string]any{"callRoomId": testCallRoomID}})
	require.NoError(t, err)
	assert.Equal(t, 0, media.leaveRoomCalls)
	ack := mustAck(t, dispatch.emitCalls[0].payload)
	assert.Equal(t, event.CallJoinWithWebRTCAck, ack.Event)
	require.NotNil(t, ack.Data.ExistingProducers)
	assert.Empty(t, ack.Data.ExistingProducers)
}

func TestJoinWithWebRTC_RequireCallFails(t *testing.T) {
	media := &stubMedia{}
	dispatch := &stubDispatcher{}
	h := newTestHandler(media, dispatch, call.ErrCallNotFound)

	err := h.handle(context.Background(), testSocketID, []any{map[string]any{"callRoomId": testCallRoomID}})
	require.NoError(t, err)
	assert.Equal(t, 0, media.createRoomCalls)
	assert.Equal(t, 0, media.createTransportCalls)
	assert.Equal(t, 0, media.leaveRoomCalls)
	require.Len(t, dispatch.emitCalls, 1)
	notFound, ok := dispatch.emitCalls[0].payload.(domainresponse.ResponsePayload[call.CallRoomRef])
	require.True(t, ok)
	assert.Equal(t, event.CallNotFound, notFound.Event)
	assert.Equal(t, testCallRoomID, notFound.Data.CallRoomID)
}

func TestJoinWithWebRTC_EmptyTransportID(t *testing.T) {
	media := &stubMedia{
		createRoom: okCreateRoom,
		createTransport: func(_ context.Context, req *mediapb.CreateWebRtcTransportRequest) (*mediapb.CreateWebRtcTransportResponse, error) {
			resp := okTransport(req.Direction)
			if req.Direction == string(call.CallDirectionSend) {
				resp.Id = ""
			}
			return resp, nil
		},
	}
	h := newTestHandler(media, &stubDispatcher{}, nil)

	err := h.handle(context.Background(), testSocketID, []any{map[string]any{"callRoomId": testCallRoomID}})
	require.Error(t, err)
	assert.ErrorContains(t, err, "empty id")
	assert.Equal(t, 1, media.leaveRoomCalls)
}

func TestJoinWithWebRTC_ExistingProducersMapped(t *testing.T) {
	media := &stubMedia{
		createRoom:      okCreateRoom,
		createTransport: okCreateTransport,
		getProducers: func(context.Context, *mediapb.GetProducersRequest) (*mediapb.GetProducersResponse, error) {
			return &mediapb.GetProducersResponse{
				Producers: []*mediapb.ProducerInfo{
					{ProducerId: "p1", PeerId: "peer-a", Kind: "audio"},
				},
			}, nil
		},
	}
	dispatch := &stubDispatcher{}
	h := newTestHandler(media, dispatch, nil)

	require.NoError(t, h.handle(context.Background(), testSocketID, []any{map[string]any{"callRoomId": testCallRoomID}}))
	ack := mustAck(t, dispatch.emitCalls[0].payload)
	require.Len(t, ack.Data.ExistingProducers, 1)
	assert.Equal(t, "p1", ack.Data.ExistingProducers[0].ProducerID)
	assert.Equal(t, "peer-a", ack.Data.ExistingProducers[0].PeerID)
	assert.Equal(t, call.MediaKindAudio, ack.Data.ExistingProducers[0].Kind)
}

func TestJoinWithWebRTC_BadRequestOnEmptyPayload(t *testing.T) {
	errorsStub := &stubErrors{}
	h := newTestHandler(&stubMedia{}, &stubDispatcher{}, nil)
	h.errors = errorsStub

	err := h.handle(context.Background(), testSocketID, nil)
	require.NoError(t, err)
	assert.Equal(t, 1, errorsStub.badRequest)
}

func TestJoinWithWebRTC_MissingSessionSilent(t *testing.T) {
	media := &stubMedia{createRoom: okCreateRoom}
	h := newTestHandler(media, &stubDispatcher{}, nil)
	h.sessions = &stubSessions{}

	err := h.handle(context.Background(), testSocketID, []any{map[string]any{"callRoomId": testCallRoomID}})
	require.NoError(t, err)
	assert.Equal(t, 0, media.createRoomCalls)
}

func newTestHandler(media *stubMedia, dispatch *stubDispatcher, requireErr error) *Handler {
	return NewHandler(
		&stubValidator{},
		&stubSessions{session: socketsession.UserSessionData{UserID: testUserID, DeviceID: testDeviceID}},
		&stubCallState{requireErr: requireErr},
		media,
		dispatch,
		&stubErrors{},
	)
}

func mustAck(t *testing.T, payload any) domainresponse.ResponsePayload[call.JoinWithWebRTCAckData] {
	t.Helper()
	ack, ok := payload.(domainresponse.ResponsePayload[call.JoinWithWebRTCAckData])
	require.True(t, ok)
	return ack
}

func okCreateRoom(context.Context, *mediapb.CreateRoomRequest) (*mediapb.CreateRoomResponse, error) {
	return &mediapb.CreateRoomResponse{RouterRtpCapabilities: "{}"}, nil
}

func okTransport(direction string) *mediapb.CreateWebRtcTransportResponse {
	return &mediapb.CreateWebRtcTransportResponse{
		Id:             "t-" + direction,
		Direction:      direction,
		IceParameters:  "{}",
		IceCandidates:  "[]",
		DtlsParameters: "{}",
	}
}

func okCreateTransport(_ context.Context, req *mediapb.CreateWebRtcTransportRequest) (*mediapb.CreateWebRtcTransportResponse, error) {
	return okTransport(req.Direction), nil
}

type stubValidator struct{}

func (*stubValidator) Validate(call.JoinWithWebRTCPayload) error { return nil }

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
	requireErr error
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
func (s *stubCallState) ListCallMembers(context.Context, string, string) ([]call.CallMember, error) {
	return nil, nil
}

type stubDispatcher struct {
	mu        sync.Mutex
	emitCalls []struct {
		socketID string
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
func (d *stubDispatcher) RouteToUser(context.Context, string, any) error           { return nil }
func (d *stubDispatcher) RouteToUsers(context.Context, []string, any) error        { return nil }
func (d *stubDispatcher) RouteToDevice(context.Context, string, string, any) error { return nil }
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
func (e *stubErrors) EmitInternalError(context.Context, string) error      { return nil }
func (e *stubErrors) EmitNotFound(context.Context, string) error           { return nil }
func (e *stubErrors) EmitAccessDenied(context.Context, string) error       { return nil }
func (e *stubErrors) EmitAccessTokenExpired(context.Context, string) error { return nil }

type stubMedia struct {
	mu                   sync.Mutex
	createRoomCalls      int
	createTransportCalls int
	getProducersCalls    int
	leaveRoomCalls       int
	lastLeave            *mediapb.LeaveRoomRequest
	createRoom           func(context.Context, *mediapb.CreateRoomRequest) (*mediapb.CreateRoomResponse, error)
	createTransport      func(context.Context, *mediapb.CreateWebRtcTransportRequest) (*mediapb.CreateWebRtcTransportResponse, error)
	getProducers         func(context.Context, *mediapb.GetProducersRequest) (*mediapb.GetProducersResponse, error)
	leaveRoom            func(context.Context, *mediapb.LeaveRoomRequest) (*mediapb.LeaveRoomResponse, error)
}

func (m *stubMedia) CreateRoom(ctx context.Context, req *mediapb.CreateRoomRequest) (*mediapb.CreateRoomResponse, error) {
	m.mu.Lock()
	m.createRoomCalls++
	m.mu.Unlock()
	if m.createRoom != nil {
		return m.createRoom(ctx, req)
	}
	return nil, errors.New("unexpected CreateRoom")
}

func (m *stubMedia) LeaveRoom(ctx context.Context, req *mediapb.LeaveRoomRequest) (*mediapb.LeaveRoomResponse, error) {
	m.mu.Lock()
	m.leaveRoomCalls++
	m.lastLeave = req
	m.mu.Unlock()
	if m.leaveRoom != nil {
		return m.leaveRoom(ctx, req)
	}
	return &mediapb.LeaveRoomResponse{Success: true}, nil
}

func (m *stubMedia) EndRoom(context.Context, *mediapb.EndRoomRequest) (*mediapb.EndRoomResponse, error) {
	return nil, errors.New("unexpected EndRoom")
}

func (m *stubMedia) CreateWebRtcTransport(ctx context.Context, req *mediapb.CreateWebRtcTransportRequest) (*mediapb.CreateWebRtcTransportResponse, error) {
	m.mu.Lock()
	m.createTransportCalls++
	m.mu.Unlock()
	if m.createTransport != nil {
		return m.createTransport(ctx, req)
	}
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

func (m *stubMedia) GetProducers(ctx context.Context, req *mediapb.GetProducersRequest) (*mediapb.GetProducersResponse, error) {
	m.mu.Lock()
	m.getProducersCalls++
	m.mu.Unlock()
	if m.getProducers != nil {
		return m.getProducers(ctx, req)
	}
	return &mediapb.GetProducersResponse{}, nil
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
