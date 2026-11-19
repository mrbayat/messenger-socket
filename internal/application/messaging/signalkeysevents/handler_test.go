package signalkeysevents_test

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"socket-gateway-service/internal/application/messaging/signalkeysevents"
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

type stubDevices struct {
	userIDs []string
}

func (s *stubDevices) FanOut(_ context.Context, userID string) {
	s.userIDs = append(s.userIDs, userID)
}

type stubDispatch struct {
	userIDs   []string
	deviceIDs []string
	payloads  []any
	err       error
}

func (s *stubDispatch) RouteToDevice(_ context.Context, userID, deviceID string, payload any) error {
	s.userIDs = append(s.userIDs, userID)
	s.deviceIDs = append(s.deviceIDs, deviceID)
	s.payloads = append(s.payloads, payload)
	return s.err
}

func (s *stubDispatch) RouteToUser(context.Context, string, any) error    { return nil }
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

func newHandler(d *stubDispatch, logout *stubLogout, devices *stubDevices) *signalkeysevents.Handler {
	if d == nil {
		d = &stubDispatch{}
	}
	if logout == nil {
		logout = &stubLogout{}
	}
	if devices == nil {
		devices = &stubDevices{}
	}
	return signalkeysevents.NewHandler(d, logout, devices)
}

func TestHandler_Topic(t *testing.T) {
	h := newHandler(nil, nil, nil)
	assert.Equal(t, messaging.TopicSignalKeysEvents, h.Topic())
}

func TestHandler_DeviceAdded_FansDevicesChanged(t *testing.T) {
	devices := &stubDevices{}
	logout := &stubLogout{}
	h := newHandler(nil, logout, devices)

	err := h.Handle(context.Background(), envelope(messaging.ActionUserDeviceAdded, map[string]any{
		"userId":   "owner",
		"deviceId": "d1",
		"primary":  true,
	}))
	require.NoError(t, err)
	assert.Equal(t, []string{"owner"}, devices.userIDs)
	assert.Empty(t, logout.userIDs)
}

func TestHandler_DeviceAdded_MissingUserID(t *testing.T) {
	devices := &stubDevices{}
	h := newHandler(nil, nil, devices)
	err := h.Handle(context.Background(), envelope(messaging.ActionUserDeviceAdded, map[string]any{
		"deviceId": "d1",
	}))
	require.Error(t, err)
	assert.Contains(t, err.Error(), "missing userId")
	assert.Empty(t, devices.userIDs)
}

func TestHandler_DeviceRemoved_LogoutSingleDevice(t *testing.T) {
	logout := &stubLogout{}
	devices := &stubDevices{}
	h := newHandler(nil, logout, devices)

	err := h.Handle(context.Background(), envelope(messaging.ActionUserDeviceRemoved, map[string]any{
		"userId":   "owner",
		"deviceId": "web-1",
	}))
	require.NoError(t, err)
	assert.Equal(t, []string{"owner"}, logout.userIDs)
	assert.Equal(t, [][]string{{"web-1"}}, logout.devices)
	assert.Empty(t, devices.userIDs) // devices nudge is inside LogoutFanOut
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
	require.Len(t, dispatch.payloads, 1)
	assert.Equal(t, []string{"owner"}, dispatch.userIDs)
	assert.Equal(t, []string{"mobile-1"}, dispatch.deviceIDs)

	raw, err := json.Marshal(dispatch.payloads[0])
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
	assert.Empty(t, dispatch.payloads)
}

func TestHandler_UnknownAction_Skips(t *testing.T) {
	logout := &stubLogout{}
	devices := &stubDevices{}
	dispatch := &stubDispatch{}
	h := newHandler(dispatch, logout, devices)

	err := h.Handle(context.Background(), envelope("future.action", map[string]any{
		"userId": "u1",
	}))
	require.NoError(t, err)
	assert.Empty(t, logout.userIDs)
	assert.Empty(t, devices.userIDs)
	assert.Empty(t, dispatch.payloads)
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
