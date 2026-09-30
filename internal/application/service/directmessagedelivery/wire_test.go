package directmessagedelivery_test

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"socket-gateway-service/internal/application/service/directmessagedelivery"
	"socket-gateway-service/internal/domain/deviceevent"
)

func TestWireMappings_RegistersDeliveredTransformer(t *testing.T) {
	mappings := directmessagedelivery.WireMappings()
	require.Len(t, mappings, 1)
	assert.Equal(t, deviceevent.EventTypeDirectMessageDelivered, mappings[0].EventType)
	require.NotNil(t, mappings[0].DecodePayload)
	require.NotNil(t, mappings[0].Transformer)
}

func TestBuildDirectMessageDeliveredWirePayload_Success(t *testing.T) {
	env := deviceevent.DeviceEvent{
		DeviceSeq: 42,
		Payload: deviceevent.DirectMessageDeliveredPayload{
			MessageID:        "m1",
			MessageType:      "text",
			ReplyToMessageID: "r1",
			IsForward:        true,
			ChatID:           "c1",
			Timestamp:        100,
			ReceiverUserID:   "recv",
			SenderUserID:     "send",
			SenderDeviceID:   "dev",
			DisplayName:      "Ada",
			Ciphertext:       "cipher",
		},
	}
	got, ok := directmessagedelivery.BuildDirectMessageDeliveredWirePayload(env)
	require.True(t, ok)
	assert.Equal(t, int64(42), got.DeviceEventSeq)
	assert.Equal(t, "m1", got.MessageID)
	assert.Equal(t, "text", string(got.MessageType))
	assert.Equal(t, "r1", got.ReplyToMessageID)
	assert.True(t, got.IsForward)
	assert.Equal(t, "c1", got.ChatID)
	assert.Equal(t, int64(100), got.Timestamp)
	assert.Equal(t, "recv", got.ReceiverUserID)
	assert.Equal(t, "send", got.SenderUserID)
	assert.Equal(t, "dev", got.SenderDeviceID)
	assert.Equal(t, "Ada", got.DisplayName)
	assert.Equal(t, "cipher", got.Ciphertext)
}

func TestBuildDirectMessageDeliveredWirePayload_WrongPayloadType_ReturnsFalse(t *testing.T) {
	env := deviceevent.DeviceEvent{DeviceSeq: 1, Payload: "not-a-struct"}
	_, ok := directmessagedelivery.BuildDirectMessageDeliveredWirePayload(env)
	assert.False(t, ok)
}

func TestDecodeDeliveredPayload_ViaWireMappings(t *testing.T) {
	m := directmessagedelivery.WireMappings()[0]
	raw, err := json.Marshal(deviceevent.DirectMessageDeliveredPayload{
		MessageID:  "m1",
		Ciphertext: "ct",
	})
	require.NoError(t, err)

	v, err := m.DecodePayload(raw)
	require.NoError(t, err)
	p, ok := v.(deviceevent.DirectMessageDeliveredPayload)
	require.True(t, ok)
	assert.Equal(t, "m1", p.MessageID)
	assert.Equal(t, "ct", p.Ciphertext)

	_, err = m.DecodePayload([]byte("not-json"))
	require.Error(t, err)
}

func TestTransformer_ProducesSuccessEnvelope(t *testing.T) {
	m := directmessagedelivery.WireMappings()[0]
	env := deviceevent.DeviceEvent{
		DeviceSeq: 9,
		Payload: deviceevent.DirectMessageDeliveredPayload{
			MessageID:  "m1",
			Ciphertext: "ct",
			ChatID:     "c1",
		},
	}
	wire := m.Transformer(env)
	require.NotNil(t, wire)

	b, err := json.Marshal(wire)
	require.NoError(t, err)
	var envelope map[string]any
	require.NoError(t, json.Unmarshal(b, &envelope))
	assert.Equal(t, directmessagedelivery.WireEventDirectMessageDelivered, envelope["event"])
	assert.Equal(t, "success", envelope["status"])
	data, ok := envelope["data"].(map[string]any)
	require.True(t, ok)
	assert.Equal(t, float64(9), data["deviceEventSeq"])
	assert.Equal(t, "m1", data["messageId"])
	assert.NotContains(t, data, "canSeen", "canSeen is sender-only")
}

func TestTransformer_WrongPayload_ReturnsNil(t *testing.T) {
	m := directmessagedelivery.WireMappings()[0]
	assert.Nil(t, m.Transformer(deviceevent.DeviceEvent{Payload: 123}))
}
