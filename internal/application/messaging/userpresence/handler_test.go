package userpresence_test

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"socket-gateway-service/internal/application/messaging/userpresence"
	presencesubscribersvc "socket-gateway-service/internal/application/service/presencesubscriber"
	"socket-gateway-service/internal/domain/routing"
)

type stubDispatch struct {
	routeDeviceFn func(ctx context.Context, userID, deviceID string, payload any) error
	calls         [][2]string
}

func (d *stubDispatch) EmitLocal(context.Context, string, any) error { return nil }
func (d *stubDispatch) RouteToUser(context.Context, string, any) error {
	return nil
}
func (d *stubDispatch) RouteToUsers(context.Context, []string, any) error { return nil }
func (d *stubDispatch) RouteToDevice(ctx context.Context, userID, deviceID string, payload any) error {
	d.calls = append(d.calls, [2]string{userID, deviceID})
	if d.routeDeviceFn != nil {
		return d.routeDeviceFn(ctx, userID, deviceID, payload)
	}
	return nil
}
func (d *stubDispatch) Route(context.Context, routing.OutboundMessage) (routing.DeliveryOutcome, error) {
	return routing.DeliveryOutcome{}, nil
}

type stubPresence struct {
	subsFn func(ctx context.Context, watchedUserID string) ([]presencesubscribersvc.Subscriber, error)
}

func (s *stubPresence) Subscribe(context.Context, string, string, string) error { return nil }
func (s *stubPresence) Unsubscribe(context.Context, string, string) error       { return nil }
func (s *stubPresence) Subscribers(ctx context.Context, watchedUserID string) ([]presencesubscribersvc.Subscriber, error) {
	if s.subsFn != nil {
		return s.subsFn(ctx, watchedUserID)
	}
	return nil, nil
}

func presenceEnvelope(userID, status string, lastSeen int64) []byte {
	raw, _ := json.Marshal(map[string]any{
		"id":     "evt-1",
		"action": "presence",
		"data": map[string]any{
			"userId":     userID,
			"status":     status,
			"lastSeenAt": lastSeen,
		},
		"timestamp": "2024-01-01T00:00:00Z",
		"metadata":  map[string]any{"service": "presence"},
	})
	return raw
}

func TestHandler_Subject(t *testing.T) {
	h := userpresence.NewHandler(&stubDispatch{}, &stubPresence{}, "presence.user")
	assert.Equal(t, "presence.user", h.Subject())
}

func TestHandler_Handle_MalformedJSON_ReturnsError(t *testing.T) {
	h := userpresence.NewHandler(&stubDispatch{}, &stubPresence{}, "presence.user")
	err := h.Handle(context.Background(), "presence.user", []byte("not-json"))
	require.Error(t, err)
	assert.Contains(t, err.Error(), "decode envelope")
}

func TestHandler_Handle_EmptyUserID_ReturnsError(t *testing.T) {
	h := userpresence.NewHandler(&stubDispatch{}, &stubPresence{}, "presence.user")
	err := h.Handle(context.Background(), "presence.user", presenceEnvelope("", "ONLINE", 0))
	require.Error(t, err)
	assert.Contains(t, err.Error(), "userId is required")
}

func TestHandler_Handle_UnknownStatus_ReturnsError(t *testing.T) {
	h := userpresence.NewHandler(&stubDispatch{}, &stubPresence{}, "presence.user")
	err := h.Handle(context.Background(), "presence.user", presenceEnvelope("u1", "AWAY", 0))
	require.Error(t, err)
	assert.Contains(t, err.Error(), "unknown status")
}

func TestHandler_Handle_NoSubscribers_ReturnsNil(t *testing.T) {
	dispatch := &stubDispatch{}
	presence := &stubPresence{subsFn: func(_ context.Context, watched string) ([]presencesubscribersvc.Subscriber, error) {
		assert.Equal(t, "u1", watched)
		return nil, nil
	}}
	h := userpresence.NewHandler(dispatch, presence, "presence.user")
	require.NoError(t, h.Handle(context.Background(), "presence.user", presenceEnvelope("u1", "ONLINE", 0)))
	assert.Empty(t, dispatch.calls)
}

func TestHandler_Handle_SubscribersLookupError_ReturnsNil(t *testing.T) {
	dispatch := &stubDispatch{}
	presence := &stubPresence{subsFn: func(context.Context, string) ([]presencesubscribersvc.Subscriber, error) {
		return nil, errors.New("redis down")
	}}
	h := userpresence.NewHandler(dispatch, presence, "presence.user")
	require.NoError(t, h.Handle(context.Background(), "presence.user", presenceEnvelope("u1", "OFFLINE", 123)))
	assert.Empty(t, dispatch.calls)
}

func TestHandler_Handle_FansOutToEachSubscriber_ContinuesOnRouteError(t *testing.T) {
	dispatch := &stubDispatch{routeDeviceFn: func(_ context.Context, userID, deviceID string, _ any) error {
		if deviceID == "d1" {
			return errors.New("route fail")
		}
		return nil
	}}
	presence := &stubPresence{subsFn: func(context.Context, string) ([]presencesubscribersvc.Subscriber, error) {
		return []presencesubscribersvc.Subscriber{
			{UserID: "s1", DeviceID: "d1"},
			{UserID: "s2", DeviceID: "d2"},
		}, nil
	}}
	h := userpresence.NewHandler(dispatch, presence, "presence.user")
	require.NoError(t, h.Handle(context.Background(), "presence.user", presenceEnvelope("u1", "ONLINE", 99)))
	assert.Equal(t, [][2]string{{"s1", "d1"}, {"s2", "d2"}}, dispatch.calls)
}
