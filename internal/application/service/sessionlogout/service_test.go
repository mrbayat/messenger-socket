package sessionlogout_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"socket-gateway-service/internal/application/service/eventdispatcher"
	"socket-gateway-service/internal/application/service/sessionlogout"
	"socket-gateway-service/internal/domain/deviceevent"
)

type stubDispatch struct {
	deviceIDs []string
	eventType deviceevent.EventType
	builders  map[string]eventdispatcher.PayloadBuilder
	options   *eventdispatcher.DispatchOptions
	err       error
}

func (d *stubDispatch) DispatchToDevices(
	_ context.Context,
	deviceIDs []string,
	eventType deviceevent.EventType,
	payloadBuilders map[string]eventdispatcher.PayloadBuilder,
	options *eventdispatcher.DispatchOptions,
) error {
	d.deviceIDs = append([]string(nil), deviceIDs...)
	d.eventType = eventType
	d.builders = payloadBuilders
	d.options = options
	return d.err
}

type stubDevices struct {
	calls []string
}

func (s *stubDevices) FanOut(_ context.Context, userID string) {
	s.calls = append(s.calls, userID)
}

func TestFanOut_DispatchesEachDeviceThenNotifiesSubscribers(t *testing.T) {
	dispatch := &stubDispatch{}
	devices := &stubDevices{}
	svc := sessionlogout.NewService(dispatch, devices)

	require.NotPanics(t, func() {
		svc.FanOut(context.Background(), "owner", []string{"d1", "d2"})
	})

	assert.Equal(t, []string{"d1", "d2"}, dispatch.deviceIDs)
	assert.Equal(t, deviceevent.EventTypeSessionLogout, dispatch.eventType)
	require.NotNil(t, dispatch.options)
	assert.NotNil(t, dispatch.options.Transformer)
	assert.Equal(t, map[string]string{"d1": "owner", "d2": "owner"}, dispatch.options.DeviceUserIDs)
	require.Len(t, dispatch.builders, 2)
	_, ok := dispatch.builders["d1"]().(deviceevent.SessionLogoutPayload)
	assert.True(t, ok)
	assert.Equal(t, []string{"owner"}, devices.calls)
}

func TestFanOut_SkipsBlankAndDuplicateDeviceIDs(t *testing.T) {
	dispatch := &stubDispatch{}
	devices := &stubDevices{}
	svc := sessionlogout.NewService(dispatch, devices)

	svc.FanOut(context.Background(), "owner", []string{"", " d1 ", "d1", "d2"})
	assert.Equal(t, []string{"d1", "d2"}, dispatch.deviceIDs)
	assert.Equal(t, []string{"owner"}, devices.calls)
}

func TestFanOut_NoUsableDevices_SkipsDispatchButStillNotifies(t *testing.T) {
	dispatch := &stubDispatch{}
	devices := &stubDevices{}
	svc := sessionlogout.NewService(dispatch, devices)

	svc.FanOut(context.Background(), "owner", []string{"", "  "})
	assert.Nil(t, dispatch.deviceIDs)
	assert.Equal(t, []string{"owner"}, devices.calls)
}

func TestFanOut_DispatchError_StillNotifiesSubscribers(t *testing.T) {
	dispatch := &stubDispatch{err: assert.AnError}
	devices := &stubDevices{}
	svc := sessionlogout.NewService(dispatch, devices)

	svc.FanOut(context.Background(), "owner", []string{"d1"})
	assert.Equal(t, []string{"d1"}, dispatch.deviceIDs)
	assert.Equal(t, []string{"owner"}, devices.calls)
}
