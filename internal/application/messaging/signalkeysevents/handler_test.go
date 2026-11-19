package signalkeysevents_test

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"socket-gateway-service/internal/application/messaging/signalkeysevents"
	presencesubscribersvc "socket-gateway-service/internal/application/service/presencesubscriber"
	"socket-gateway-service/internal/domain/messaging"
	"socket-gateway-service/internal/domain/routing"
)

type stubLogout struct {
	userIDs []string
	devices [][]string
	err     error
}

func (s *stubLogout) FanOut(_ context.Context, userID string, devices []string) error {
	s.userIDs = append(s.userIDs, userID)
	s.devices = append(s.devices, devices)
	return s.err
}

type stubPresence struct {
	subs []presencesubscribersvc.Subscriber
	err  error
}

func (s *stubPresence) Subscribe(context.Context, string, string, string) error { return nil }
func (s *stubPresence) SubscribeGroup(context.Context, string, string) error    { return nil }
func (s *stubPresence) Unsubscribe(context.Context, string, string) error       { return nil }
func (s *stubPresence) UnsubscribeGroup(context.Context, string, string) error  { return nil }
func (s *stubPresence) GroupSubscribers(context.Context, []string) (map[string][]string, error) {
	return map[string][]string{}, nil
}
func (s *stubPresence) Subscribers(context.Context, string) ([]presencesubscribersvc.Subscriber, error) {
	if s.err != nil {
		return nil, s.err
	}
	return s.subs, nil
}

type stubDispatch struct {
	routeUserIDs      []string
	routeUserPayloads []any
	deviceUserIDs     []string
	deviceIDs         []string
	devicePayloads    []any
	err               error
}

func (s *stubDispatch) RouteToDevice(_ context.Context, userID, deviceID string, payload any) error {
	s.deviceUserIDs = append(s.deviceUserIDs, userID)
	s.deviceIDs = append(s.deviceIDs, deviceID)
	s.devicePayloads = append(s.devicePayloads, payload)
	return s.err
}

func (s *stubDispatch) RouteToUser(_ context.Context, userID string, payload any) error {
	s.routeUserIDs = append(s.routeUserIDs, userID)
	s.routeUserPayloads = append(s.routeUserPayloads, payload)
	return s.err
}

func (s *stubDispatch) RouteToUsers(context.Context, []string, any) error { return nil }
func (s *stubDispatch) EmitLocal(context.Context, string, any) error      { return nil }
func (s *stubDispatch) Route(context.Context, routing.OutboundMessage) (routing.DeliveryOutcome, error) {
	return routing.DeliveryOutcome{}, nil
}

func envelope(action string, data map[string]any) []byte {
	raw, _ := json.Marshal(map[string]any{
		"id":        "018f0000-0000-7000-8000-0000000000aa",
		"action":    action,
		"data":      data,
		"timestamp": "2026-11-19T12:00:00.000Z",
		"metadata": map[string]any{
			"aggregateType": "user",
			"aggregateId":   "u1",
			"eventVersion":  "1",
			"source":        "signal-keys-service",
		},
	})
	return raw
}

func newHandler(d *stubDispatch, logout *stubLogout, presence *stubPresence) *signalkeysevents.Handler {
	if d == nil {
		d = &stubDispatch{}
	}
	if logout == nil {
		logout = &stubLogout{}
	}
	if presence == nil {
		presence = &stubPresence{}
	}
	return signalkeysevents.NewHandler(d, logout, presence)
}

func TestHandler_Topic(t *testing.T) {
	h := newHandler(nil, nil, nil)
	assert.Equal(t, messaging.TopicSignalKeysEvents, h.Topic())
}

func TestHandler_DeviceAdded_RoutesOwnerAndSubscribers(t *testing.T) {
	dispatch := &stubDispatch{}
	logout := &stubLogout{}
	presence := &stubPresence{subs: []presencesubscribersvc.Subscriber{
		{UserID: "sub-1", DeviceID: "sub-dev-1"},
		{UserID: "owner", DeviceID: "owner-dev"}, // skipped: same as owner
		{UserID: "", DeviceID: "bad"},            // skipped
	}}
	h := newHandler(dispatch, logout, presence)

	err := h.Handle(context.Background(), envelope(messaging.ActionUserDeviceAdded, map[string]any{
		"userId":   "owner",
		"deviceId": "d1",
		"primary":  true,
	}))
	require.NoError(t, err)
	assert.Equal(t, []string{"owner"}, dispatch.routeUserIDs)
	assert.Equal(t, []string{"sub-1"}, dispatch.deviceUserIDs)
	assert.Equal(t, []string{"sub-dev-1"}, dispatch.deviceIDs)
	assert.Empty(t, logout.userIDs)

	raw, err := json.Marshal(dispatch.routeUserPayloads[0])
	require.NoError(t, err)
	assert.Contains(t, string(raw), `"event":"user:update:devices"`)
	assert.Contains(t, string(raw), `"userId":"owner"`)
}

func TestHandler_DeviceAdded_MissingUserID(t *testing.T) {
	dispatch := &stubDispatch{}
	h := newHandler(dispatch, nil, nil)
	err := h.Handle(context.Background(), envelope(messaging.ActionUserDeviceAdded, map[string]any{
		"deviceId": "d1",
	}))
	require.Error(t, err)
	assert.Contains(t, err.Error(), "missing userId")
	assert.Empty(t, dispatch.routeUserIDs)
}

func TestHandler_DeviceRemoved_LogoutSingleDevice(t *testing.T) {
	logout := &stubLogout{}
	h := newHandler(nil, logout, nil)

	err := h.Handle(context.Background(), envelope(messaging.ActionUserDeviceRemoved, map[string]any{
		"userId":   "owner",
		"deviceId": "web-1",
	}))
	require.NoError(t, err)
	assert.Equal(t, []string{"owner"}, logout.userIDs)
	assert.Equal(t, [][]string{{"web-1"}}, logout.devices)
}

func TestHandler_DeviceRemoved_MissingDeviceID(t *testing.T) {
	logout := &stubLogout{}
	h := newHandler(nil, logout, nil)
	err := h.Handle(context.Background(), envelope(messaging.ActionUserDeviceRemoved, map[string]any{
		"userId": "owner",
	}))
	require.Error(t, err)
	assert.Contains(t, err.Error(), "missing deviceId")
	assert.Empty(t, logout.userIDs)
}

func TestHandler_UserDeleted_LogoutDeviceIDs(t *testing.T) {
	logout := &stubLogout{}
	h := newHandler(nil, logout, nil)

	err := h.Handle(context.Background(), envelope(messaging.ActionUserDeleted, map[string]any{
		"userId":    "owner",
		"deviceIds": []string{"d1", "d2"},
	}))
	require.NoError(t, err)
	assert.Equal(t, []string{"owner"}, logout.userIDs)
	assert.Equal(t, [][]string{{"d1", "d2"}}, logout.devices)
}

func TestHandler_UserDeleted_EmptyDeviceIDs_StillFansOut(t *testing.T) {
	logout := &stubLogout{}
	h := newHandler(nil, logout, nil)

	err := h.Handle(context.Background(), envelope(messaging.ActionUserDeleted, map[string]any{
		"userId":    "owner",
		"deviceIds": []string{},
	}))
	require.NoError(t, err)
	assert.Equal(t, []string{"owner"}, logout.userIDs)
	assert.Equal(t, [][]string{{}}, logout.devices)
}

func TestHandler_OPKLow_RoutesDEVICE_OPK_LOW(t *testing.T) {
	dispatch := &stubDispatch{}
	h := newHandler(dispatch, nil, nil)

	err := h.Handle(context.Background(), envelope(messaging.ActionKeyBundleOPKLow, map[string]any{
		"userId":   "owner",
		"deviceId": "mobile-1",
	}))
	require.NoError(t, err)
	require.Len(t, dispatch.devicePayloads, 1)
	assert.Equal(t, []string{"owner"}, dispatch.deviceUserIDs)
	assert.Equal(t, []string{"mobile-1"}, dispatch.deviceIDs)

	raw, err := json.Marshal(dispatch.devicePayloads[0])
	require.NoError(t, err)
	assert.Contains(t, string(raw), `"event":"DEVICE_OPK_LOW"`)
	assert.Contains(t, string(raw), `"remaining":"LOW"`)
}

func TestHandler_OPKLow_MissingIDs(t *testing.T) {
	dispatch := &stubDispatch{}
	h := newHandler(dispatch, nil, nil)
	err := h.Handle(context.Background(), envelope(messaging.ActionKeyBundleOPKLow, map[string]any{
		"userId": "owner",
	}))
	require.Error(t, err)
	assert.Empty(t, dispatch.devicePayloads)
}

func TestHandler_UnknownAction_Skips(t *testing.T) {
	logout := &stubLogout{}
	dispatch := &stubDispatch{}
	h := newHandler(dispatch, logout, nil)

	err := h.Handle(context.Background(), envelope("future.action", map[string]any{
		"userId": "u1",
	}))
	require.NoError(t, err)
	assert.Empty(t, logout.userIDs)
	assert.Empty(t, dispatch.routeUserIDs)
	assert.Empty(t, dispatch.devicePayloads)
}

func TestHandler_MalformedJSON(t *testing.T) {
	h := newHandler(nil, nil, nil)
	err := h.Handle(context.Background(), []byte("not-json"))
	require.Error(t, err)
	assert.Contains(t, err.Error(), "decode envelope")
}

func TestHandler_LogoutError_Propagates(t *testing.T) {
	logout := &stubLogout{err: assert.AnError}
	h := newHandler(nil, logout, nil)
	err := h.Handle(context.Background(), envelope(messaging.ActionUserDeviceRemoved, map[string]any{
		"userId":   "owner",
		"deviceId": "d1",
	}))
	require.Error(t, err)
	assert.ErrorIs(t, err, assert.AnError)
}

func TestNormalizeSingleDeviceLogout(t *testing.T) {
	userID, devices, err := messaging.NormalizeSingleDeviceLogout("  u1  ", "  d1  ")
	require.NoError(t, err)
	assert.Equal(t, "u1", userID)
	assert.Equal(t, []string{"d1"}, devices)
}
