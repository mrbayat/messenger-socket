package directmessagesendersync_test

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"socket-gateway-service/internal/application/service/directmessagesendersync"
	"socket-gateway-service/internal/domain/deviceevent"
)

func syncPayload(canSeen bool) deviceevent.DirectMessageSyncPayload {
	return deviceevent.DirectMessageSyncPayload{
		DirectMessageDeliveredPayload: deviceevent.DirectMessageDeliveredPayload{MessageID: "m1", Ciphertext: "ct"},
		CanSeen:                       canSeen,
	}
}

func transformToData(t *testing.T, payload any) map[string]any {
	t.Helper()
	m := directmessagesendersync.WireMappings()[0]
	wire := m.Transformer(deviceevent.DeviceEvent{DeviceSeq: 7, Payload: payload})
	require.NotNil(t, wire)

	b, err := json.Marshal(wire)
	require.NoError(t, err)
	var envelope map[string]any
	require.NoError(t, json.Unmarshal(b, &envelope))
	assert.Equal(t, directmessagesendersync.WireEventDirectMessageSync, envelope["event"])
	data, ok := envelope["data"].(map[string]any)
	require.True(t, ok)
	return data
}

func TestSyncTransformer_CanSeenTrue(t *testing.T) {
	data := transformToData(t, syncPayload(true))

	assert.Equal(t, true, data["canSeen"])
	assert.Equal(t, "m1", data["messageId"], "shared fields stay flat in data")
	assert.Equal(t, float64(7), data["deviceEventSeq"])
}

// The sync wire must be exactly the pre-existing field set plus canSeen,
// all flat under data, so clients that ignore canSeen are unaffected.
func TestSyncTransformer_WireIsLegacyFieldsPlusCanSeen(t *testing.T) {
	full := deviceevent.DirectMessageSyncPayload{
		DirectMessageDeliveredPayload: deviceevent.DirectMessageDeliveredPayload{
			MessageID: "m1", MessageType: "text", ReplyToMessageID: "r1", IsForward: true,
			ChatID: "c1", Timestamp: 100, ReceiverUserID: "recv", SenderUserID: "send",
			SenderDeviceID: "dev", DisplayName: "Ada", Ciphertext: "ct",
		},
		CanSeen: true,
	}
	data := transformToData(t, full)

	keys := make([]string, 0, len(data))
	for k := range data {
		keys = append(keys, k)
	}
	assert.ElementsMatch(t, []string{
		"deviceEventSeq", "messageId", "messageType", "replyToMessageId", "isForward",
		"chatId", "timestamp", "receiverUserId", "senderUserId", "senderDeviceId",
		"displayName", "ciphertext",
		"canSeen",
	}, keys)
	assert.Equal(t, "text", data["messageType"])
	assert.Equal(t, "r1", data["replyToMessageId"])
	assert.Equal(t, true, data["isForward"])
	assert.Equal(t, "c1", data["chatId"])
	assert.Equal(t, float64(100), data["timestamp"])
	assert.Equal(t, "recv", data["receiverUserId"])
	assert.Equal(t, "send", data["senderUserId"])
	assert.Equal(t, "dev", data["senderDeviceId"])
	assert.Equal(t, "ct", data["ciphertext"])
}

func TestSyncTransformer_CanSeenFalse(t *testing.T) {
	data := transformToData(t, syncPayload(false))

	assert.Equal(t, false, data["canSeen"], "false must be serialised, not omitted")
}

func TestSyncTransformer_WrongPayloadType_ReturnsNil(t *testing.T) {
	m := directmessagesendersync.WireMappings()[0]
	assert.Nil(t, m.Transformer(deviceevent.DeviceEvent{
		Payload: deviceevent.DirectMessageDeliveredPayload{MessageID: "m1"},
	}))
}

func TestSyncReplay_LegacyPayloadWithoutCanSeenDecodesTrue(t *testing.T) {
	m := directmessagesendersync.WireMappings()[0]
	decoded, err := m.DecodePayload([]byte(`{"messageId":"m1","ciphertext":"ct"}`))
	require.NoError(t, err)

	data := transformToData(t, decoded)
	assert.Equal(t, true, data["canSeen"])
}

func TestSyncReplay_StoredPayloadRoundTrips(t *testing.T) {
	for _, canSeen := range []bool{true, false} {
		raw, err := json.Marshal(syncPayload(canSeen))
		require.NoError(t, err)

		m := directmessagesendersync.WireMappings()[0]
		decoded, err := m.DecodePayload(raw)
		require.NoError(t, err)

		data := transformToData(t, decoded)
		assert.Equal(t, canSeen, data["canSeen"])
		assert.Equal(t, "m1", data["messageId"])
	}
}
