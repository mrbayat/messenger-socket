package directmessage_test

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"socket-gateway-service/internal/domain/chat/chatid"
	"socket-gateway-service/internal/domain/chat/directmessage"
)

const validChatIDUnpinMessage = "cccccccccccccccccccc"

func validPayloadUnpinMessage() directmessage.UnpinChatMessagePayload {
	return directmessage.UnpinChatMessagePayload{
		ChatID:         validChatIDUnpinMessage,
		MessageID:      "018f1234-5678-7890-abcd-ef1234567890",
		ReceiverUserID: "018f1234-5678-7890-abcd-ef1234567891",
	}
}

func TestUnpinChatMessage_Validate_Valid(t *testing.T) {
	require.NoError(t, validPayloadUnpinMessage().Validate())
	emptyReceiver := validPayloadUnpinMessage()
	emptyReceiver.ReceiverUserID = ""
	require.NoError(t, emptyReceiver.Validate(), "receiverUserId is optional")
}

func TestUnpinChatMessage_Validate_Invalid(t *testing.T) {
	tests := []struct {
		name     string
		mutate   func(*directmessage.UnpinChatMessagePayload)
		contains []string
	}{
		{"empty chatId", func(p *directmessage.UnpinChatMessagePayload) { p.ChatID = "" }, []string{"chatId: required"}},
		{
			name:     "chatId below min",
			mutate:   func(p *directmessage.UnpinChatMessagePayload) { p.ChatID = strings.Repeat("a", chatid.MinLen-1) },
			contains: []string{"chatId: below minimum length of 20"},
		},
		{"empty messageId", func(p *directmessage.UnpinChatMessagePayload) { p.MessageID = "" }, []string{"messageId: required"}},
		{"invalid messageId", func(p *directmessage.UnpinChatMessagePayload) { p.MessageID = "not-uuid" }, []string{"messageId: must be a valid uuidv7"}},
		{"invalid receiverUserId", func(p *directmessage.UnpinChatMessagePayload) { p.ReceiverUserID = "bad" }, []string{"receiverUserId: must be a valid uuidv7"}},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			p := validPayloadUnpinMessage()
			tc.mutate(&p)
			err := p.Validate()
			require.Error(t, err)
			for _, sub := range tc.contains {
				assert.ErrorContains(t, err, sub)
			}
		})
	}
}
