package userupdatedevices_test

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	presencesubscribersvc "socket-gateway-service/internal/application/service/presencesubscriber"
	"socket-gateway-service/internal/application/service/userupdatedevices"
	"socket-gateway-service/internal/domain/event"
	"socket-gateway-service/internal/domain/routing"
	"socket-gateway-service/internal/domain/userdevice"
)

type stubDispatch struct {
	routeUserErr error
	routeUser    []string
	userPayload  any
	deviceCalls  [][2]string
	deviceFn     func(userID, deviceID string) error
}

func (d *stubDispatch) EmitLocal(context.Context, string, any) error { return nil }
func (d *stubDispatch) RouteToUser(_ context.Context, userID string, payload any) error {
	d.routeUser = append(d.routeUser, userID)
	d.userPayload = payload
	return d.routeUserErr
}
func (d *stubDispatch) RouteToUsers(context.Context, []string, any) error { return nil }
func (d *stubDispatch) RouteToDevice(_ context.Context, userID, deviceID string, _ any) error {
	d.deviceCalls = append(d.deviceCalls, [2]string{userID, deviceID})
	if d.deviceFn != nil {
		return d.deviceFn(userID, deviceID)
	}
	return nil
}
func (d *stubDispatch) Route(context.Context, routing.OutboundMessage) (routing.DeliveryOutcome, error) {
	return routing.DeliveryOutcome{}, nil
}

type stubPresence struct {
	watched string
	subs    []presencesubscribersvc.Subscriber
	err     error
}

func (s *stubPresence) Subscribe(context.Context, string, string, string) error { return nil }
func (s *stubPresence) SubscribeGroup(context.Context, string, string) error   { return nil }
func (s *stubPresence) Unsubscribe(context.Context, string, string) error      { return nil }
func (s *stubPresence) UnsubscribeGroup(context.Context, string, string) error { return nil }
func (s *stubPresence) GroupSubscribers(context.Context, []string) (map[string][]string, error) {
	return nil, nil
}
func (s *stubPresence) Subscribers(_ context.Context, watchedUserID string) ([]presencesubscribersvc.Subscriber, error) {
	s.watched = watchedUserID
	if s.err != nil {
		return nil, s.err
	}
	return s.subs, nil
}

func payloadJSON(t *testing.T, payload any) map[string]any {
	t.Helper()
	raw, err := json.Marshal(payload)
	require.NoError(t, err)
	var out map[string]any
	require.NoError(t, json.Unmarshal(raw, &out))
	return out
}

func TestFanOut_RoutesOwnerAndSubscribersWithUserID(t *testing.T) {
	dispatch := &stubDispatch{}
	presence := &stubPresence{subs: []presencesubscribersvc.Subscriber{
		{UserID: "s1", DeviceID: "d1"},
		{UserID: "s2", DeviceID: "d2"},
		{UserID: "owner", DeviceID: "owner-device"},
	}}
	svc := userupdatedevices.NewService(dispatch, presence)

	require.NotPanics(t, func() {
		svc.FanOut(context.Background(), "owner")
	})

	assert.Equal(t, []string{"owner"}, dispatch.routeUser)
	assert.Equal(t, "owner", presence.watched)
	assert.Equal(t, [][2]string{{"s1", "d1"}, {"s2", "d2"}}, dispatch.deviceCalls)

	got := payloadJSON(t, dispatch.userPayload)
	assert.Equal(t, event.UserUpdateDevices, got["event"])
	assert.Equal(t, "success", got["status"])
	data, ok := got["data"].(map[string]any)
	require.True(t, ok)
	assert.Equal(t, "owner", data["userId"])
}

func TestFanOut_NoSubscribers_StillRoutesOwner(t *testing.T) {
	dispatch := &stubDispatch{}
	svc := userupdatedevices.NewService(dispatch, &stubPresence{})
	svc.FanOut(context.Background(), "owner")
	assert.Equal(t, []string{"owner"}, dispatch.routeUser)
	assert.Empty(t, dispatch.deviceCalls)
}

func TestFanOut_SubscribersLookupError_OwnerStillNotified(t *testing.T) {
	dispatch := &stubDispatch{}
	presence := &stubPresence{err: errors.New("redis down")}
	svc := userupdatedevices.NewService(dispatch, presence)
	svc.FanOut(context.Background(), "owner")
	assert.Equal(t, []string{"owner"}, dispatch.routeUser)
	assert.Empty(t, dispatch.deviceCalls)
}

func TestFanOut_SubscriberRouteError_Continues(t *testing.T) {
	dispatch := &stubDispatch{deviceFn: func(_, deviceID string) error {
		if deviceID == "d1" {
			return errors.New("route fail")
		}
		return nil
	}}
	presence := &stubPresence{subs: []presencesubscribersvc.Subscriber{
		{UserID: "s1", DeviceID: "d1"},
		{UserID: "s2", DeviceID: "d2"},
	}}
	svc := userupdatedevices.NewService(dispatch, presence)
	svc.FanOut(context.Background(), "owner")
	assert.Equal(t, [][2]string{{"s1", "d1"}, {"s2", "d2"}}, dispatch.deviceCalls)
}

func TestFanOut_OwnerRouteError_DoesNotPanic(t *testing.T) {
	dispatch := &stubDispatch{routeUserErr: errors.New("down")}
	presence := &stubPresence{subs: []presencesubscribersvc.Subscriber{
		{UserID: "s1", DeviceID: "d1"},
	}}
	svc := userupdatedevices.NewService(dispatch, presence)
	require.NotPanics(t, func() {
		svc.FanOut(context.Background(), "owner")
	})
	assert.Equal(t, [][2]string{{"s1", "d1"}}, dispatch.deviceCalls)
}

func TestFanOut_EmptyUserID_NoEmit(t *testing.T) {
	dispatch := &stubDispatch{}
	svc := userupdatedevices.NewService(dispatch, &stubPresence{subs: []presencesubscribersvc.Subscriber{
		{UserID: "s1", DeviceID: "d1"},
	}})
	svc.FanOut(context.Background(), "  ")
	assert.Empty(t, dispatch.routeUser)
	assert.Empty(t, dispatch.deviceCalls)
}

var _ userdevice.DevicesChangedFanOut = (*userupdatedevices.Service)(nil)
