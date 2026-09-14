package sessionlogout

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"socket-gateway-service/internal/domain/deviceevent"
	"socket-gateway-service/internal/domain/event"
	domainresponse "socket-gateway-service/internal/domain/response"
)

func TestToSessionLogoutWirePayload(t *testing.T) {
	got := toSessionLogoutWirePayload(deviceevent.DeviceEvent{
		DeviceSeq: 7,
		EventType: deviceevent.EventTypeSessionLogout,
		Payload:   deviceevent.SessionLogoutPayload{},
	})
	ack, ok := got.(domainresponse.ResponsePayload[SessionLogoutWirePayload])
	require.True(t, ok)
	assert.Equal(t, event.SessionLogout, ack.Event)
	assert.Equal(t, domainresponse.StatusSuccess, ack.Status)
	assert.Equal(t, int64(7), ack.Data.DeviceEventSeq)
}

func TestToSessionLogoutWirePayload_WrongPayload_ReturnsNil(t *testing.T) {
	assert.Nil(t, toSessionLogoutWirePayload(deviceevent.DeviceEvent{
		Payload: deviceevent.ChatPinnedPayload{},
	}))
}

func TestDecodeSessionLogoutPayload(t *testing.T) {
	got, err := decodeSessionLogoutPayload([]byte(`{}`))
	require.NoError(t, err)
	_, ok := got.(deviceevent.SessionLogoutPayload)
	assert.True(t, ok)
}

func TestDecodeSessionLogoutPayload_InvalidJSON(t *testing.T) {
	_, err := decodeSessionLogoutPayload([]byte(`not-json`))
	require.Error(t, err)
}

func TestWireMappings_RoundTrip(t *testing.T) {
	mappings := WireMappings()
	require.Len(t, mappings, 1)
	assert.Equal(t, deviceevent.EventTypeSessionLogout, mappings[0].EventType)

	raw, err := json.Marshal(deviceevent.SessionLogoutPayload{})
	require.NoError(t, err)
	decoded, err := mappings[0].DecodePayload(raw)
	require.NoError(t, err)

	wire := mappings[0].Transformer(deviceevent.DeviceEvent{
		DeviceSeq: 3,
		Payload:   decoded,
	})
	ack, ok := wire.(domainresponse.ResponsePayload[SessionLogoutWirePayload])
	require.True(t, ok)
	assert.Equal(t, int64(3), ack.Data.DeviceEventSeq)
}
