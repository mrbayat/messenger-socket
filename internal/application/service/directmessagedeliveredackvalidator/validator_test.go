package directmessagedeliveredackvalidator

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"socket-gateway-service/internal/domain/chat/directmessage"
	"socket-gateway-service/internal/domain/chat/chatid"
)

const validChatID = "cccccccccccccccccccc"

func validPayload() directmessage.DirectChatDeliveredAckPayload {
	return directmessage.DirectChatDeliveredAckPayload{
		ChatID:             validChatID,
		SenderID:           "018f1234-5678-7890-abcd-ef1234567890",
		LastDeliveredMsgID: "018f1234-5678-7890-abcd-ef1234567891",
	}
}

func TestValidate_Valid(t *testing.T) {
	svc := NewService()
	require.NoError(t, svc.Validate(validPayload()))
}

func TestValidate_Invalid(t *testing.T) {
	tests := []struct {
		name     string
		mutate   func(*directmessage.DirectChatDeliveredAckPayload)
		contains []string
	}{
		{"empty chatId", func(p *directmessage.DirectChatDeliveredAckPayload) { p.ChatID = "" }, []string{"chatId: required"}},
		{
			name:     "chatId below min",
			mutate:   func(p *directmessage.DirectChatDeliveredAckPayload) { p.ChatID = strings.Repeat("a", chatid.MinLen-1) },
			contains: []string{"chatId: below minimum length of 20"},
		},
		{
			name:     "chatId over max",
			mutate:   func(p *directmessage.DirectChatDeliveredAckPayload) { p.ChatID = strings.Repeat("a", chatid.MaxLen+1) },
			contains: []string{"chatId: exceeds maximum length of 100"},
		},
		{"empty senderId", func(p *directmessage.DirectChatDeliveredAckPayload) { p.SenderID = "" }, []string{"senderId: required"}},
		{"invalid senderId", func(p *directmessage.DirectChatDeliveredAckPayload) { p.SenderID = "not-uuid" }, []string{"senderId: must be a valid uuidv7"}},
		{"empty lastDeliveredMsgId", func(p *directmessage.DirectChatDeliveredAckPayload) { p.LastDeliveredMsgID = "" }, []string{"lastDeliveredMsgId: required"}},
		{"invalid lastDeliveredMsgId", func(p *directmessage.DirectChatDeliveredAckPayload) { p.LastDeliveredMsgID = "bad" }, []string{"lastDeliveredMsgId: must be a valid uuidv7"}},
		{
			name: "multiple violations",
			mutate: func(p *directmessage.DirectChatDeliveredAckPayload) {
				p.ChatID = ""
				p.SenderID = "bad"
				p.LastDeliveredMsgID = "worse"
			},
			contains: []string{"chatId: required", "senderId: must be a valid uuidv7", "lastDeliveredMsgId: must be a valid uuidv7"},
		},
	}

	svc := NewService()
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			p := validPayload()
			tc.mutate(&p)
			err := svc.Validate(p)
			require.Error(t, err)
			for _, sub := range tc.contains {
				assert.ErrorContains(t, err, sub)
			}
		})
	}
}
