package directmessage_test

import (
	"encoding/base64"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"socket-gateway-service/internal/domain/chat/chatid"
	"socket-gateway-service/internal/domain/chat/directmessage"
	domainciphertext "socket-gateway-service/internal/domain/ciphertext"
)

const (
	validChatIDEdit       = "cccccccccccccccccccc"
	validMessageIDEdit    = "018f1234-5678-7890-abcd-ef1234567890"
	validReceiverUserEdit = "018f1234-5678-7890-abcd-ef1234567891"
	validDeviceIDEdit     = "018f1234-5678-7890-abcd-ef1234567892"
)

func validEnvelopeEdit() directmessage.MessageEnvelope {
	return directmessage.MessageEnvelope{DeviceID: validDeviceIDEdit, Ciphertext: "YWJj"}
}

func validPayloadEdit() directmessage.EditDirectChatMessagePayload {
	return directmessage.EditDirectChatMessagePayload{
		MessageID:      validMessageIDEdit,
		ChatID:         validChatIDEdit,
		ReceiverUserID: validReceiverUserEdit,
		Envelopes:      []directmessage.MessageEnvelope{validEnvelopeEdit()},
	}
}

func repeatEnvelopesEdit(n int) []directmessage.MessageEnvelope {
	out := make([]directmessage.MessageEnvelope, 0, n)
	for i := 0; i < n; i++ {
		out = append(out, validEnvelopeEdit())
	}
	return out
}

func TestEdit_Unit_ValidPayloads_ReturnNil(t *testing.T) {

	raw := make([]byte, (domainciphertext.MaxLen/4)*3)
	maxCiphertext := base64.StdEncoding.EncodeToString(raw)
	require.LessOrEqual(t, len(maxCiphertext), domainciphertext.MaxLen)

	cases := []struct {
		name    string
		payload directmessage.EditDirectChatMessagePayload
	}{
		{"baseline", validPayloadEdit()},
		{
			name: "max_envelopes_boundary",
			payload: func() directmessage.EditDirectChatMessagePayload {
				p := validPayloadEdit()
				p.Envelopes = repeatEnvelopesEdit(directmessage.MaxEnvelopesPerMessage)
				return p
			}(),
		},
		{
			name: "ciphertext_at_max_length",
			payload: func() directmessage.EditDirectChatMessagePayload {
				p := validPayloadEdit()
				p.Envelopes = []directmessage.MessageEnvelope{{DeviceID: validDeviceIDEdit, Ciphertext: maxCiphertext}}
				return p
			}(),
		},
		{
			name: "companion_envelope_valid",
			payload: func() directmessage.EditDirectChatMessagePayload {
				p := validPayloadEdit()
				p.Envelopes = []directmessage.MessageEnvelope{{
					IsSenderCompanion: true,
					DeviceID:          validDeviceIDEdit,
					Ciphertext:        "YWJj",
				}}
				return p
			}(),
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			assert.NoError(t, tc.payload.Validate())
		})
	}
}

func TestEdit_Unit_InvalidCommonFields_ReturnError(t *testing.T) {

	cases := []struct {
		name     string
		mutate   func(*directmessage.EditDirectChatMessagePayload)
		contains []string
	}{
		{"empty_message_id", func(p *directmessage.EditDirectChatMessagePayload) { p.MessageID = "" }, []string{"messageId: required"}},
		{"invalid_message_id", func(p *directmessage.EditDirectChatMessagePayload) { p.MessageID = "not-uuid" }, []string{"messageId: must be a valid uuidv7"}},
		{"empty_chat_id", func(p *directmessage.EditDirectChatMessagePayload) { p.ChatID = "" }, []string{"chatId: required"}},
		{
			name:     "chat_id_below_min",
			mutate:   func(p *directmessage.EditDirectChatMessagePayload) { p.ChatID = strings.Repeat("a", chatid.MinLen-1) },
			contains: []string{"chatId: below minimum length of 20"},
		},
		{"empty_receiver_user_id", func(p *directmessage.EditDirectChatMessagePayload) { p.ReceiverUserID = "" }, []string{"receiverUserId: required"}},
		{"invalid_receiver_user_id", func(p *directmessage.EditDirectChatMessagePayload) { p.ReceiverUserID = "bad" }, []string{"receiverUserId: must be a valid uuidv7"}},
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
			p := validPayloadEdit()
			tc.mutate(&p)
			err := p.Validate()
			require.Error(t, err)
			for _, want := range tc.contains {
				assert.ErrorContains(t, err, want)
			}
		})
	}
}

func TestEdit_Unit_InvalidEnvelopes_ReturnError(t *testing.T) {

	overMaxCiphertext := base64.StdEncoding.EncodeToString([]byte(strings.Repeat("x", domainciphertext.MaxLen)))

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
			p.Envelopes = repeatEnvelopesEdit(directmessage.MaxEnvelopesPerMessage + 1)
		}, []string{"envelopes: count exceeds maximum of 5"}},
		{"missing_device_id", func(p *directmessage.EditDirectChatMessagePayload) {
			p.Envelopes = []directmessage.MessageEnvelope{{Ciphertext: "YWJj"}}
		}, []string{"envelopes[0].deviceId: required"}},
		{"invalid_device_id", func(p *directmessage.EditDirectChatMessagePayload) {
			p.Envelopes = []directmessage.MessageEnvelope{{DeviceID: "bad", Ciphertext: "YWJj"}}
		}, []string{"envelopes[0].deviceId: must be a valid uuidv7"}},
		{"missing_ciphertext", func(p *directmessage.EditDirectChatMessagePayload) {
			p.Envelopes = []directmessage.MessageEnvelope{{DeviceID: validDeviceIDEdit}}
		}, []string{"envelopes[0].ciphertext: required"}},
		{"invalid_ciphertext_base64", func(p *directmessage.EditDirectChatMessagePayload) {
			p.Envelopes = []directmessage.MessageEnvelope{{DeviceID: validDeviceIDEdit, Ciphertext: "@@@not-base64@@@"}}
		}, []string{"envelopes[0].ciphertext: invalid-base64"}},
		{"ciphertext_over_max_length", func(p *directmessage.EditDirectChatMessagePayload) {
			p.Envelopes = []directmessage.MessageEnvelope{{DeviceID: validDeviceIDEdit, Ciphertext: overMaxCiphertext}}
		}, []string{"envelopes[0].ciphertext: exceeds maximum length of 65536"}},
		{"both_missing", func(p *directmessage.EditDirectChatMessagePayload) {
			p.Envelopes = []directmessage.MessageEnvelope{{}}
		}, []string{"envelopes[0].deviceId: required", "envelopes[0].ciphertext: required"}},
		{
			name: "over_cap_and_structural_together",
			mutate: func(p *directmessage.EditDirectChatMessagePayload) {
				env := repeatEnvelopesEdit(directmessage.MaxEnvelopesPerMessage + 1)
				env[4] = directmessage.MessageEnvelope{}
				p.Envelopes = env
			},
			contains: []string{"envelopes: count exceeds maximum of 5", "envelopes[4].deviceId: required", "envelopes[4].ciphertext: required"},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			p := validPayloadEdit()
			tc.mutate(&p)
			err := p.Validate()
			require.Error(t, err)
			for _, want := range tc.contains {
				assert.ErrorContains(t, err, want)
			}
		})
	}
}

func TestEdit_Unit_CommonFailureGatesEnvelopeLayer_ReturnsOnlyCommonError(t *testing.T) {
	p := validPayloadEdit()
	p.MessageID = ""
	p.Envelopes = nil

	err := p.Validate()
	require.Error(t, err)
	assert.ErrorContains(t, err, "messageId: required")
	assert.NotContains(t, err.Error(), "envelopes")
}
