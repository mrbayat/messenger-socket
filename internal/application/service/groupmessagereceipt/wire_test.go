package groupmessagereceipt

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"socket-gateway-service/internal/domain/deviceevent"
	"socket-gateway-service/internal/domain/event"
	domainresponse "socket-gateway-service/internal/domain/response"
)

func samplePayload(status uint8) deviceevent.GroupMessageReceiptPayload {
	return deviceevent.GroupMessageReceiptPayload{
		GroupID:                "g1",
		MessageID:              "m1",
		Status:                 status,
		ExpectedRecipientCount: 2,
		TimestampMs:            time.Date(2026, 11, 14, 10, 15, 30, 123000000, time.UTC).UnixMilli(),
	}
}

func TestToGroupMessageReceiptWirePayload_Delivered(t *testing.T) {
	got := toGroupMessageReceiptWirePayload(deviceevent.DeviceEvent{
		DeviceSeq: 7,
		EventType: deviceevent.EventTypeGroupMessageDelivered,
		Payload:   samplePayload(1),
	})
	ack, ok := got.(domainresponse.ResponsePayload[GroupMessageReceiptWirePayload])
	require.True(t, ok)
	assert.Equal(t, event.GroupMessageDeliveredSync, ack.Event)
	assert.Equal(t, int64(7), ack.Data.DeviceEventSeq)
	assert.Equal(t, uint8(1), ack.Data.Status)
	assert.True(t, ack.Data.Timestamp.Equal(time.UnixMilli(samplePayload(1).TimestampMs).UTC()))
}

func TestToGroupMessageReceiptWirePayload_Read(t *testing.T) {
	got := toGroupMessageReceiptWirePayload(deviceevent.DeviceEvent{
		DeviceSeq: 3,
		EventType: deviceevent.EventTypeGroupMessageRead,
		Payload:   samplePayload(2),
	})
	ack, ok := got.(domainresponse.ResponsePayload[GroupMessageReceiptWirePayload])
	require.True(t, ok)
	assert.Equal(t, event.GroupMessageReadSync, ack.Event)
	assert.Equal(t, uint8(2), ack.Data.Status)
}

func TestToGroupMessageReceiptWirePayload_WrongPayload_ReturnsNil(t *testing.T) {
	assert.Nil(t, toGroupMessageReceiptWirePayload(deviceevent.DeviceEvent{
		EventType: deviceevent.EventTypeGroupMessageDelivered,
		Payload:   deviceevent.UserSyncContactsPayload{},
	}))
}

func TestDecodeGroupMessageReceiptPayload_InvalidJSON(t *testing.T) {
	_, err := decodeGroupMessageReceiptPayload([]byte(`not-json`))
	require.Error(t, err)
}

func TestWireMappings_RoundTrip(t *testing.T) {
	mappings := WireMappings()
	require.Len(t, mappings, 2)
	assert.Equal(t, deviceevent.EventTypeGroupMessageDelivered, mappings[0].EventType)
	assert.Equal(t, deviceevent.EventTypeGroupMessageRead, mappings[1].EventType)

	raw, err := json.Marshal(samplePayload(1))
	require.NoError(t, err)
	decoded, err := mappings[0].DecodePayload(raw)
	require.NoError(t, err)
	wire := mappings[0].Transformer(deviceevent.DeviceEvent{
		DeviceSeq: 9,
		EventType: deviceevent.EventTypeGroupMessageDelivered,
		Payload:   decoded,
	})
	ack, ok := wire.(domainresponse.ResponsePayload[GroupMessageReceiptWirePayload])
	require.True(t, ok)
	assert.Equal(t, event.GroupMessageDeliveredSync, ack.Event)
	assert.Equal(t, int64(9), ack.Data.DeviceEventSeq)
}
