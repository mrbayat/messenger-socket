package editdirectmessagevalidator_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"socket-gateway-service/internal/application/service/editdirectmessagevalidator"
	"socket-gateway-service/internal/domain/chat/directmessage"
)

func validEnvelope() directmessage.MessageEnvelope {
	return directmessage.MessageEnvelope{DeviceID: "device-1", Ciphertext: "cipher-1"}
}

func validPayload() directmessage.EditDirectChatMessagePayload {
	return directmessage.EditDirectChatMessagePayload{
		MessageID:      "msg-1",
		ChatID:         "chat-1",
		ReceiverUserID: "user-1",
		Envelopes:      []directmessage.MessageEnvelope{validEnvelope()},
	}
}

func repeatEnvelopes(n int) []directmessage.MessageEnvelope {
	out := make([]directmessage.MessageEnvelope, 0, n)
	for i := 0; i < n; i++ {
		out = append(out, validEnvelope())
	}
	return out
}

func TestUnit_ValidPayloads_ReturnNil(t *testing.T) {
	svc := editdirectmessagevalidator.NewService()

	cases := []struct {
		name    string
		payload directmessage.EditDirectChatMessagePayload
	}{
		{"baseline", validPayload()},
		{
			name: "max_envelopes_boundary",
			payload: func() directmessage.EditDirectChatMessagePayload {
				p := validPayload()
				p.Envelopes = repeatEnvelopes(directmessage.MaxEnvelopesPerMessage)
				return p
			}(),
		},
		{
			name: "unicode_fields",
			payload: func() directmessage.EditDirectChatMessagePayload {
				p := validPayload()
				p.MessageID = "پیام"
				p.ChatID = "چت-🚀"
				p.ReceiverUserID = "用户"
				p.Envelopes = []directmessage.MessageEnvelope{{DeviceID: "دستگاه", Ciphertext: "🔐"}}
				return p
			}(),
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			assert.NoError(t, svc.Validate(tc.payload))
		})
	}
}

func TestUnit_InvalidCommonFields_ReturnError(t *testing.T) {
	svc := editdirectmessagevalidator.NewService()

	cases := []struct {
		name     string
		mutate   func(*directmessage.EditDirectChatMessagePayload)
		contains []string
	}{
		{"empty_message_id", func(p *directmessage.EditDirectChatMessagePayload) { p.MessageID = "" }, []string{"messageId: required"}},
		{"empty_chat_id", func(p *directmessage.EditDirectChatMessagePayload) { p.ChatID = "" }, []string{"chatId: required"}},
		{"empty_receiver_user_id", func(p *directmessage.EditDirectChatMessagePayload) { p.ReceiverUserID = "" }, []string{"receiverUserId: required"}},
		{
			name: "all_common_missing",
			mutate: func(p *directmessage.EditDirectChatMessagePayload) {
				p.MessageID = ""
				p.ChatID = ""
				p.ReceiverUserID = ""
			},
			contains: []string{"messageId: required", "chatId: required", "receiverUserId: required"},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			p := validPayload()
			tc.mutate(&p)
			err := svc.Validate(p)
			require.Error(t, err)
			for _, want := range tc.contains {
				assert.ErrorContains(t, err, want)
			}
		})
	}
}

func TestUnit_InvalidEnvelopes_ReturnError(t *testing.T) {
	svc := editdirectmessagevalidator.NewService()

	cases := []struct {
		name     string
		mutate   func(*directmessage.EditDirectChatMessagePayload)
		contains []string
	}{
		{"nil_envelopes", func(p *directmessage.EditDirectChatMessagePayload) { p.Envelopes = nil }, []string{"envelopes: required and must be non-empty"}},
		{"empty_envelopes", func(p *directmessage.EditDirectChatMessagePayload) {
			p.Envelopes = []directmessage.MessageEnvelope{}
		}, []string{"envelopes: required and must be non-empty"}},
		{"over_max_envelopes", func(p *directmessage.EditDirectChatMessagePayload) {
			p.Envelopes = repeatEnvelopes(directmessage.MaxEnvelopesPerMessage + 1)
		}, []string{"envelopes: count exceeds maximum of 6"}},
		{"missing_device_id", func(p *directmessage.EditDirectChatMessagePayload) {
			p.Envelopes = []directmessage.MessageEnvelope{{Ciphertext: "c"}}
		}, []string{"envelopes[0].deviceId: required"}},
		{"missing_ciphertext", func(p *directmessage.EditDirectChatMessagePayload) {
			p.Envelopes = []directmessage.MessageEnvelope{{DeviceID: "d"}}
		}, []string{"envelopes[0].ciphertext: required"}},
		{"both_missing", func(p *directmessage.EditDirectChatMessagePayload) {
			p.Envelopes = []directmessage.MessageEnvelope{{}}
		}, []string{"envelopes[0].deviceId: required", "envelopes[0].ciphertext: required"}},
		{
			name: "over_cap_and_structural_together",
			mutate: func(p *directmessage.EditDirectChatMessagePayload) {
				env := repeatEnvelopes(directmessage.MaxEnvelopesPerMessage + 1)
				env[1] = directmessage.MessageEnvelope{}
				p.Envelopes = env
			},
			contains: []string{"envelopes: count exceeds maximum of 6", "envelopes[1].deviceId: required", "envelopes[1].ciphertext: required"},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			p := validPayload()
			tc.mutate(&p)
			err := svc.Validate(p)
			require.Error(t, err)
			for _, want := range tc.contains {
				assert.ErrorContains(t, err, want)
			}
		})
	}
}

func TestUnit_CommonFailureGatesEnvelopeLayer_ReturnsOnlyCommonError(t *testing.T) {
	svc := editdirectmessagevalidator.NewService()
	p := validPayload()
	p.MessageID = ""
	p.Envelopes = nil

	err := svc.Validate(p)
	require.Error(t, err)
	assert.ErrorContains(t, err, "messageId: required")
	assert.NotContains(t, err.Error(), "envelopes")
}
