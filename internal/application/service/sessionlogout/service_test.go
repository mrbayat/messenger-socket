package sessionlogout_test

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"socket-gateway-service/internal/application/service/sessionlogout"
	"socket-gateway-service/internal/domain/event"
	domainresponse "socket-gateway-service/internal/domain/response"
	"socket-gateway-service/internal/domain/routing"
)

type stubDispatch struct {
	deviceCalls [][2]string
	deviceFn    func(userID, deviceID string) error
}

func (d *stubDispatch) EmitLocal(context.Context, string, any) error      { return nil }
func (d *stubDispatch) RouteToUser(context.Context, string, any) error    { return nil }
func (d *stubDispatch) RouteToUsers(context.Context, []string, any) error { return nil }
func (d *stubDispatch) RouteToDevice(_ context.Context, userID, deviceID string, payload any) error {
	d.deviceCalls = append(d.deviceCalls, [2]string{userID, deviceID})
	if d.deviceFn != nil {
		return d.deviceFn(userID, deviceID)
	}
	_ = payload
	return nil
}
func (d *stubDispatch) Route(context.Context, routing.OutboundMessage) (routing.DeliveryOutcome, error) {
	return routing.DeliveryOutcome{}, nil
}

type stubDevices struct {
	calls []string
}

func (s *stubDevices) FanOut(_ context.Context, userID string) {
	s.calls = append(s.calls, userID)
}

func TestFanOut_LogsOutEachDeviceThenNotifiesSubscribers(t *testing.T) {
	dispatch := &stubDispatch{}
	devices := &stubDevices{}
	svc := sessionlogout.NewService(dispatch, devices)

	require.NotPanics(t, func() {
		svc.FanOut(context.Background(), "owner", []string{"d1", "d2"})
	})

	assert.Equal(t, [][2]string{{"owner", "d1"}, {"owner", "d2"}}, dispatch.deviceCalls)
	assert.Equal(t, []string{"owner"}, devices.calls)
}

func TestFanOut_DeviceRouteError_ContinuesAndStillNotifies(t *testing.T) {
	dispatch := &stubDispatch{deviceFn: func(_, deviceID string) error {
		if deviceID == "d1" {
			return errors.New("route fail")
		}
		return nil
	}}
	devices := &stubDevices{}
	svc := sessionlogout.NewService(dispatch, devices)

	svc.FanOut(context.Background(), "owner", []string{"d1", "d2"})
	assert.Equal(t, [][2]string{{"owner", "d1"}, {"owner", "d2"}}, dispatch.deviceCalls)
	assert.Equal(t, []string{"owner"}, devices.calls)
}

func TestFanOut_SessionLogoutPayload(t *testing.T) {
	d := &capturingDispatch{}
	svc := sessionlogout.NewService(d, &stubDevices{})
	svc.FanOut(context.Background(), "owner", []string{"d1"})
	require.Len(t, d.payloads, 1)
	ack, ok := d.payloads[0].(domainresponse.ResponsePayload[struct{}])
	require.True(t, ok)
	assert.Equal(t, event.SessionLogout, ack.Event)
}

type capturingDispatch struct {
	payloads []any
}

func (d *capturingDispatch) EmitLocal(context.Context, string, any) error      { return nil }
func (d *capturingDispatch) RouteToUser(context.Context, string, any) error    { return nil }
func (d *capturingDispatch) RouteToUsers(context.Context, []string, any) error { return nil }
func (d *capturingDispatch) RouteToDevice(_ context.Context, _, _ string, payload any) error {
	d.payloads = append(d.payloads, payload)
	return nil
}
func (d *capturingDispatch) Route(context.Context, routing.OutboundMessage) (routing.DeliveryOutcome, error) {
	return routing.DeliveryOutcome{}, nil
}
