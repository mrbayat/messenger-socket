package directmessage

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"socket-gateway-service/internal/domain/chat"
)

func TestEnvelopeCountBounds(t *testing.T) {
	assert.Equal(t, 1, MinEnvelopesPerMessage)
	assert.Equal(t, 5, MaxEnvelopesPerMessage)
	assert.Less(t, MinEnvelopesPerMessage, MaxEnvelopesPerMessage)
	assert.GreaterOrEqual(t, MinEnvelopesPerMessage, 1)
}

func TestStatusSuccessConstant(t *testing.T) {
	assert.Equal(t, "success", StatusSuccess)
}

func TestDirectChatMessagePayloadJSONTags(t *testing.T) {
	p := DirectChatMessagePayload{
		MessageID:      "m1",
		MessageType:    chat.MessageTypeText,
		ChatID:         "c1",
		Timestamp:      100,
		ReceiverUserID: "r1",
		Envelopes: []MessageEnvelope{
			{IsSenderCompanion: false, DeviceID: "d1", Ciphertext: "cipher"},
		},
	}
	raw, err := json.Marshal(p)
	require.NoError(t, err)
	s := string(raw)
	assert.Contains(t, s, `"messageId":"m1"`)
	assert.Contains(t, s, `"messageType":"text"`)
	assert.Contains(t, s, `"chatId":"c1"`)
	assert.Contains(t, s, `"receiverUserId":"r1"`)
	assert.Contains(t, s, `"deviceId":"d1"`)
	assert.Contains(t, s, `"isSenderCompanion":false`)
	// optional fields omitted when zero
	assert.NotContains(t, s, "replyToMessageId")
	assert.NotContains(t, s, "isForward")
}

func TestDirectChatMessagePayloadOptionalFieldsEmitted(t *testing.T) {
	p := DirectChatMessagePayload{
		MessageID:        "m1",
		ReplyToMessageID: "m0",
		IsForward:        true,
	}
	raw, err := json.Marshal(p)
	require.NoError(t, err)
	s := string(raw)
	assert.Contains(t, s, `"replyToMessageId":"m0"`)
	assert.Contains(t, s, `"isForward":true`)
}

func TestDirectMessageSendResponseEnvelopeJSON(t *testing.T) {
	env := DirectMessageSendResponseEnvelope{
		Event:  "DIRECT_MESSAGE_SEND",
		Status: StatusSuccess,
		Data: DirectMessageSendResponseData{
			ChatID:          "c1",
			MessageID:       "server-id",
			ClientMessageID: "client-id",
			CanSeen:         true,
		},
	}
	raw, err := json.Marshal(env)
	require.NoError(t, err)
	s := string(raw)
	assert.Contains(t, s, `"event":"DIRECT_MESSAGE_SEND"`)
	assert.Contains(t, s, `"status":"success"`)
	assert.Contains(t, s, `"messageId":"server-id"`)
	assert.Contains(t, s, `"clientMessageId":"client-id"`)
	assert.Contains(t, s, `"canSeen":true`)

	env.Data.CanSeen = false
	raw, err = json.Marshal(env)
	require.NoError(t, err)
	assert.Contains(t, string(raw), `"canSeen":false`, "false must be serialised, not omitted")
}
