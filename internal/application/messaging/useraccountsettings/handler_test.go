package useraccountsettings_test

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"socket-gateway-service/internal/application/messaging/useraccountsettings"
	"socket-gateway-service/internal/domain/messaging"
	"socket-gateway-service/internal/domain/routing"
	"socket-gateway-service/internal/domain/userdevice"
)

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

type stubDevices struct {
	ids []string
	err error
}

func (s *stubDevices) GetUserDeviceIDs(context.Context, string) ([]string, error) {
	return nil, errors.New("not implemented")
}
func (s *stubDevices) GetOtherUserDeviceIDs(context.Context, string, string) ([]string, error) {
	if s.err != nil {
		return nil, s.err
	}
	return append([]string(nil), s.ids...), nil
}
func (s *stubDevices) GetUserDevices(context.Context, string) ([]userdevice.UserDeviceInfo, error) {
	return nil, errors.New("not implemented")
}
func (s *stubDevices) GetOtherUserDevices(context.Context, string, string) ([]userdevice.UserDeviceInfo, error) {
	return nil, errors.New("not implemented")
}
func (s *stubDevices) EnsureUserDevicesCached(context.Context, string) {}

func envelope(action string, data map[string]any) []byte {
	raw, _ := json.Marshal(map[string]any{
		"id":        "019abcde-0000-7000-8000-000000000001",
		"action":    action,
		"data":      data,
		"timestamp": "2026-11-22T06:30:00Z",
		"metadata": map[string]any{
			"aggregateType": "user",
			"aggregateId":   "user-1",
			"eventVersion":  "1",
			"source":        "user-account-service",
			"actorId":       "user-1",
		},
	})
	return raw
}

func TestHandler_Topic(t *testing.T) {
	h := useraccountsettings.NewHandler(&stubDispatch{}, &stubDevices{})
	assert.Equal(t, messaging.TopicUserAccountEvents, h.Topic())
}

func TestHandler_ProfileUpdated_RoutesOtherDevices(t *testing.T) {
	for _, action := range []string{
		messaging.ActionUserDisplayNameUpdated,
		messaging.ActionUserBioUpdated,
	} {
		t.Run(action, func(t *testing.T) {
			dispatch := &stubDispatch{}
			devices := &stubDevices{ids: []string{"d2", "d3"}}
			h := useraccountsettings.NewHandler(dispatch, devices)

			err := h.Handle(context.Background(), envelope(action, map[string]any{
				"userId":   "user-1",
				"deviceId": "d1",
			}))
			require.NoError(t, err)
			assert.Equal(t, []string{"user-1", "user-1"}, dispatch.userIDs)
			assert.Equal(t, []string{"d2", "d3"}, dispatch.deviceIDs)

			raw, err := json.Marshal(dispatch.payloads[0])
			require.NoError(t, err)
			assert.Contains(t, string(raw), `"event":"user:update:profile"`)
			assert.Contains(t, string(raw), `"userId":"user-1"`)
			assert.Contains(t, string(raw), `"deviceId":"d1"`)
		})
	}
}

func TestHandler_ProfileUpdated_NoOtherDevices_NoRoute(t *testing.T) {
	dispatch := &stubDispatch{}
	h := useraccountsettings.NewHandler(dispatch, &stubDevices{ids: nil})

	err := h.Handle(context.Background(), envelope(messaging.ActionUserDisplayNameUpdated, map[string]any{
		"userId":   "user-1",
		"deviceId": "d1",
	}))
	require.NoError(t, err)
	assert.Empty(t, dispatch.deviceIDs)
}

func TestHandler_ProfileUpdated_MissingUserID(t *testing.T) {
	dispatch := &stubDispatch{}
	h := useraccountsettings.NewHandler(dispatch, &stubDevices{})
	err := h.Handle(context.Background(), envelope(messaging.ActionUserBioUpdated, map[string]any{
		"deviceId": "d1",
	}))
	require.Error(t, err)
	assert.Contains(t, err.Error(), "missing userId")
	assert.Empty(t, dispatch.deviceIDs)
}

func TestHandler_ProfileUpdated_MissingDeviceID(t *testing.T) {
	dispatch := &stubDispatch{}
	h := useraccountsettings.NewHandler(dispatch, &stubDevices{})
	err := h.Handle(context.Background(), envelope(messaging.ActionUserDisplayNameUpdated, map[string]any{
		"userId": "user-1",
	}))
	require.Error(t, err)
	assert.Contains(t, err.Error(), "missing deviceId")
	assert.Empty(t, dispatch.deviceIDs)
}

func TestHandler_ProfileUpdated_DeviceLookupError(t *testing.T) {
	dispatch := &stubDispatch{}
	h := useraccountsettings.NewHandler(dispatch, &stubDevices{err: assert.AnError})
	err := h.Handle(context.Background(), envelope(messaging.ActionUserBioUpdated, map[string]any{
		"userId":   "user-1",
		"deviceId": "d1",
	}))
	require.Error(t, err)
	assert.ErrorIs(t, err, assert.AnError)
	assert.Empty(t, dispatch.deviceIDs)
}

func TestHandler_UnknownAction_Skips(t *testing.T) {
	dispatch := &stubDispatch{}
	h := useraccountsettings.NewHandler(dispatch, &stubDevices{ids: []string{"d2"}})
	err := h.Handle(context.Background(), envelope("FutureAction", map[string]any{
		"userId":   "user-1",
		"deviceId": "d1",
	}))
	require.NoError(t, err)
	assert.Empty(t, dispatch.deviceIDs)
}
