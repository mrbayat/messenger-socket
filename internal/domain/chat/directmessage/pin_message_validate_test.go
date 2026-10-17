package directmessage_test

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"socket-gateway-service/internal/domain/chat/chatid"
	"socket-gateway-service/internal/domain/chat/directmessage"
)

const validChatIDPinMessage = "cccccccccccccccccccc"

func validPayloadPinMessage() directmessage.PinChatMessagePayload {
	return directmessage.PinChatMessagePayload{
		ChatID:         validChatIDPinMessage,
		MessageID:      "018f1234-5678-7890-abcd-ef1234567890",
		ReceiverUserID: "018f1234-5678-7890-abcd-ef1234567891",
	}
}

func TestPinChatMessage_Validate_Valid(t *testing.T) {
	require.NoError(t, validPayloadPinMessage().Validate())
}

func TestPinChatMessage_Validate_Invalid(t *testing.T) {
	tests := []struct {
		name     string
		mutate   func(*directmessage.PinChatMessagePayload)
		contains []string
	}{
		{"empty chatId", func(p *directmessage.PinChatMessagePayload) { p.ChatID = "" }, []string{"chatId: required"}},
		{
			name:     "chatId below min",
			mutate:   func(p *directmessage.PinChatMessagePayload) { p.ChatID = strings.Repeat("a", chatid.MinLen-1) },
			contains: []string{"chatId: below minimum length of 20"},
		},
		{
			name:     "chatId over max",
			mutate:   func(p *directmessage.PinChatMessagePayload) { p.ChatID = strings.Repeat("a", chatid.MaxLen+1) },
			contains: []string{"chatId: exceeds maximum length of 100"},
		},
		{"empty messageId", func(p *directmessage.PinChatMessagePayload) { p.MessageID = "" }, []string{"messageId: required"}},
		{"invalid messageId", func(p *directmessage.PinChatMessagePayload) { p.MessageID = "not-uuid" }, []string{"messageId: must be a valid uuidv7"}},
		{"empty receiverUserId", func(p *directmessage.PinChatMessagePayload) { p.ReceiverUserID = "" }, []string{"receiverUserId: required"}},
		{"invalid receiverUserId", func(p *directmessage.PinChatMessagePayload) { p.ReceiverUserID = "bad" }, []string{"receiverUserId: must be a valid uuidv7"}},
		{
			name: "multiple violations",
			mutate: func(p *directmessage.PinChatMessagePayload) {
				p.ChatID = ""
				p.MessageID = "bad"
				p.ReceiverUserID = "worse"
			},
			contains: []string{"chatId: required", "messageId: must be a valid uuidv7", "receiverUserId: must be a valid uuidv7"},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			p := validPayloadPinMessage()
			tc.mutate(&p)
			err := p.Validate()
			require.Error(t, err)
			for _, sub := range tc.contains {
				assert.ErrorContains(t, err, sub)
			}
		})
	}
}
