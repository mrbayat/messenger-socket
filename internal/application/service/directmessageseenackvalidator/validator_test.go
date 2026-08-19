package directmessageseenackvalidator

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"socket-gateway-service/internal/domain/chat/directmessage"
)

func validPayload() directmessage.DirectChatSeenAckPayload {
	return directmessage.DirectChatSeenAckPayload{
		ChatID:        "chat-1",
		SenderID:      "018f1234-5678-7890-abcd-ef1234567890",
		LastSeenMsgID: "018f1234-5678-7890-abcd-ef1234567891",
	}
}

func TestValidate_Valid(t *testing.T) {
	svc := NewService()
	require.NoError(t, svc.Validate(validPayload()))
}

func TestValidate_Invalid(t *testing.T) {
	tests := []struct {
		name     string
		mutate   func(*directmessage.DirectChatSeenAckPayload)
		contains []string
	}{
		{"empty chatId", func(p *directmessage.DirectChatSeenAckPayload) { p.ChatID = "" }, []string{"chatId: required"}},
		{"empty senderId", func(p *directmessage.DirectChatSeenAckPayload) { p.SenderID = "" }, []string{"senderId: required"}},
		{"invalid senderId", func(p *directmessage.DirectChatSeenAckPayload) { p.SenderID = "not-uuid" }, []string{"senderId: must be a valid uuidv7"}},
		{"empty lastSeenMsgId", func(p *directmessage.DirectChatSeenAckPayload) { p.LastSeenMsgID = "" }, []string{"lastSeenMsgId: required"}},
		{"invalid lastSeenMsgId", func(p *directmessage.DirectChatSeenAckPayload) { p.LastSeenMsgID = "bad" }, []string{"lastSeenMsgId: must be a valid uuidv7"}},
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
