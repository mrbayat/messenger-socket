package usersynccontacts_test

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"socket-gateway-service/internal/application/service/eventdispatcher"
	"socket-gateway-service/internal/application/service/usersynccontacts"
	"socket-gateway-service/internal/domain/deviceevent"
	"socket-gateway-service/internal/domain/messaging"
	"socket-gateway-service/internal/domain/userdevice"
)

type stubDispatch struct {
	calls     int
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
	d.calls++
	d.deviceIDs = append([]string(nil), deviceIDs...)
	d.eventType = eventType
	d.builders = payloadBuilders
	d.options = options
	return d.err
}

type stubDevices struct {
	ids         []string
	err         error
	gotUser     string
	gotExcluded string
}

func (s *stubDevices) GetUserDeviceIDs(context.Context, string) ([]string, error) {
	return nil, errors.New("must use GetOtherUserDeviceIDs")
}
func (s *stubDevices) GetOtherUserDeviceIDs(_ context.Context, userID, excluded string) ([]string, error) {
	s.gotUser, s.gotExcluded = userID, excluded
	return s.ids, s.err
}
func (s *stubDevices) GetUserDevices(context.Context, string) ([]userdevice.UserDeviceInfo, error) {
	return nil, nil
}
func (s *stubDevices) GetOtherUserDevices(context.Context, string, string) ([]userdevice.UserDeviceInfo, error) {
	return nil, nil
}
func (s *stubDevices) EnsureUserDevicesCached(context.Context, string) {}

func contacts() []messaging.ContactData {
	return []messaging.ContactData{
		{ContactUserID: "c1", DirectChatID: "chat1", ContactPhone: "+1", ContactDisplayName: "Ada"},
	}
}

func TestFanOut_DispatchesToOtherDevicesViaSubstrate(t *testing.T) {
	dispatch := &stubDispatch{}
	devs := &stubDevices{ids: []string{"dev-a", "dev-b"}}
	svc := usersynccontacts.NewService(dispatch, devs)

	require.NoError(t, svc.FanOut(context.Background(), "u1", "dev-origin", contacts()))

	assert.Equal(t, "u1", devs.gotUser)
	assert.Equal(t, "dev-origin", devs.gotExcluded)
	assert.Equal(t, []string{"dev-a", "dev-b"}, dispatch.deviceIDs)
	assert.Equal(t, deviceevent.EventTypeUserSyncContacts, dispatch.eventType)
	require.NotNil(t, dispatch.options)
	assert.NotNil(t, dispatch.options.Transformer)
	assert.Equal(t, map[string]string{"dev-a": "u1", "dev-b": "u1"}, dispatch.options.DeviceUserIDs)
	require.Len(t, dispatch.builders, 2)

	payload, ok := dispatch.builders["dev-a"]().(deviceevent.UserSyncContactsPayload)
	require.True(t, ok)
	assert.Equal(t, []deviceevent.UserSyncContact{
		{ContactUserID: "c1", DirectChatID: "chat1", ContactPhone: "+1", ContactDisplayName: "Ada"},
	}, payload.Contacts)
}

func TestFanOut_SkipsBlankAndDuplicateDeviceIDs(t *testing.T) {
	dispatch := &stubDispatch{}
	svc := usersynccontacts.NewService(dispatch, &stubDevices{ids: []string{"", " d1 ", "d1", "d2"}})

	require.NoError(t, svc.FanOut(context.Background(), "u1", "", contacts()))
	assert.Equal(t, []string{"d1", "d2"}, dispatch.deviceIDs)
}

func TestFanOut_NoOtherDevices_SkipsDispatch(t *testing.T) {
	dispatch := &stubDispatch{}
	svc := usersynccontacts.NewService(dispatch, &stubDevices{ids: []string{}})

	require.NoError(t, svc.FanOut(context.Background(), "u1", "dev-origin", contacts()))
	assert.Zero(t, dispatch.calls)
}

func TestFanOut_DeviceLookupError_Propagates(t *testing.T) {
	dispatch := &stubDispatch{}
	svc := usersynccontacts.NewService(dispatch, &stubDevices{err: errors.New("redis down")})

	require.Error(t, svc.FanOut(context.Background(), "u1", "dev-origin", contacts()))
	assert.Zero(t, dispatch.calls)
}

func TestFanOut_DispatchError_IsSwallowed(t *testing.T) {
	dispatch := &stubDispatch{err: assert.AnError}
	svc := usersynccontacts.NewService(dispatch, &stubDevices{ids: []string{"d1"}})

	require.NoError(t, svc.FanOut(context.Background(), "u1", "", contacts()))
	assert.Equal(t, 1, dispatch.calls)
}
