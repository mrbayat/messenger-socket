package typingbroadcaster_test

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"socket-gateway-service/internal/application/service/typingbroadcaster"
	"socket-gateway-service/internal/domain/routing"
)

type stubOnline struct {
	fn func(ctx context.Context, userID string) (bool, error)
}

func (s *stubOnline) AddDevice(context.Context, string, string) error    { return nil }
func (s *stubOnline) RemoveDevice(context.Context, string, string) error { return nil }
func (s *stubOnline) GetDevices(context.Context, string) ([]string, error) {
	return nil, nil
}
func (s *stubOnline) IsOnline(ctx context.Context, userID string) (bool, error) {
	if s.fn != nil {
		return s.fn(ctx, userID)
	}
	return false, nil
}
func (s *stubOnline) CountDevices(context.Context, string) (int64, error) { return 0, nil }

type stubDispatch struct {
	routeUsersFn func(ctx context.Context, userIDs []string, payload any) error
	calls        int
}

func (d *stubDispatch) EmitLocal(context.Context, string, any) error { return nil }
func (d *stubDispatch) RouteToUser(context.Context, string, any) error {
	return nil
}
func (d *stubDispatch) RouteToUsers(ctx context.Context, userIDs []string, payload any) error {
	d.calls++
	if d.routeUsersFn != nil {
		return d.routeUsersFn(ctx, userIDs, payload)
	}
	return nil
}
func (d *stubDispatch) RouteToDevice(context.Context, string, string, any) error {
	return nil
}
func (d *stubDispatch) Route(context.Context, routing.OutboundMessage) (routing.DeliveryOutcome, error) {
	return routing.DeliveryOutcome{}, nil
}

func TestBroadcastToOtherActiveUsers_EmptyRecipients_NoOp(t *testing.T) {
	dispatch := &stubDispatch{}
	svc := typingbroadcaster.NewService(&stubOnline{}, dispatch)
	require.NoError(t, svc.BroadcastToOtherActiveUsers(context.Background(), "c", "s", nil, "EVT", map[string]string{}))
	assert.Equal(t, 0, dispatch.calls)
}

func TestBroadcastToOtherActiveUsers_NobodyOnline_NoRoute(t *testing.T) {
	dispatch := &stubDispatch{}
	online := &stubOnline{fn: func(context.Context, string) (bool, error) { return false, nil }}
	svc := typingbroadcaster.NewService(online, dispatch)
	require.NoError(t, svc.BroadcastToOtherActiveUsers(context.Background(), "c", "s", []string{"u1", "u2"}, "EVT", "p"))
	assert.Equal(t, 0, dispatch.calls)
}

func TestBroadcastToOtherActiveUsers_AnyOnline_Routes(t *testing.T) {
	dispatch := &stubDispatch{routeUsersFn: func(_ context.Context, userIDs []string, payload any) error {
		assert.Equal(t, []string{"u1", "u2"}, userIDs)
		require.NotNil(t, payload)
		return nil
	}}
	online := &stubOnline{fn: func(_ context.Context, userID string) (bool, error) {
		return userID == "u2", nil
	}}
	svc := typingbroadcaster.NewService(online, dispatch)
	require.NoError(t, svc.BroadcastToOtherActiveUsers(context.Background(), "c", "s", []string{"u1", "u2"}, "CHAT_TYPING_START", map[string]any{"x": 1}))
	assert.Equal(t, 1, dispatch.calls)
}

func TestBroadcastToOtherActiveUsers_OnlineCheckError_Propagates(t *testing.T) {
	boom := errors.New("redis")
	online := &stubOnline{fn: func(context.Context, string) (bool, error) { return false, boom }}
	dispatch := &stubDispatch{}
	svc := typingbroadcaster.NewService(online, dispatch)
	err := svc.BroadcastToOtherActiveUsers(context.Background(), "c", "s", []string{"u1"}, "EVT", nil)
	assert.ErrorIs(t, err, boom)
	assert.Equal(t, 0, dispatch.calls)
}

func TestBroadcastToOtherActiveUsers_RouteError_Propagates(t *testing.T) {
	boom := errors.New("route failed")
	online := &stubOnline{fn: func(context.Context, string) (bool, error) { return true, nil }}
	dispatch := &stubDispatch{routeUsersFn: func(context.Context, []string, any) error { return boom }}
	svc := typingbroadcaster.NewService(online, dispatch)
	err := svc.BroadcastToOtherActiveUsers(context.Background(), "c", "s", []string{"u1"}, "EVT", "p")
	assert.ErrorIs(t, err, boom)
}
