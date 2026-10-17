package directmessagevalidator_test

import (
	"encoding/base64"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"socket-gateway-service/internal/application/service/directmessagevalidator"
	"socket-gateway-service/internal/domain/chat"
	"socket-gateway-service/internal/domain/chat/chatid"
	"socket-gateway-service/internal/domain/chat/directmessage"
	domainciphertext "socket-gateway-service/internal/domain/ciphertext"
)

const (
	validChatID       = "cccccccccccccccccccc"
	validMessageID    = "018f1234-5678-7890-abcd-ef1234567890"
	validReceiverUser = "018f1234-5678-7890-abcd-ef1234567891"
	validSenderUser   = "018f1234-5678-7890-abcd-ef1234567894" // ≠ receiver — normal chat
	validDeviceID     = "018f1234-5678-7890-abcd-ef1234567892"
	validReplyToMsgID = "018f1234-5678-7890-abcd-ef1234567893"
)

func validEnvelope() directmessage.MessageEnvelope {
	return directmessage.MessageEnvelope{
		IsSenderCompanion: false,
		DeviceID:          validDeviceID,
		Ciphertext:        "YWJj",
	}
}

func validPayload() directmessage.DirectChatMessagePayload {
	return directmessage.DirectChatMessagePayload{
		MessageID:      validMessageID,
		MessageType:    chat.MessageTypeText,
		ChatID:         validChatID,
		Timestamp:      1_700_000_000,
		ReceiverUserID: validReceiverUser,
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
	svc := directmessagevalidator.NewService()

	raw := make([]byte, (domainciphertext.MaxLen/4)*3)
	maxCiphertext := base64.StdEncoding.EncodeToString(raw)
	require.LessOrEqual(t, len(maxCiphertext), domainciphertext.MaxLen)

	allTypes := []chat.MessageType{
		chat.MessageTypeText,
		chat.MessageTypeImage,
		chat.MessageTypeVideo,
		chat.MessageTypeAudio,
		chat.MessageTypeDocument,
		chat.MessageTypeVoice,
		chat.MessageTypeLocation,
		chat.MessageTypeCameraVideo,
		chat.MessageTypeCall,
	}

	cases := []struct {
		name    string
		payload directmessage.DirectChatMessagePayload
	}{
		{"baseline", validPayload()},
		{
			name: "max_envelopes_boundary",
			payload: func() directmessage.DirectChatMessagePayload {
				p := validPayload()
				p.Envelopes = repeatEnvelopes(directmessage.MaxEnvelopesPerMessage)
				return p
			}(),
		},
		{
			name: "ciphertext_at_max_length",
			payload: func() directmessage.DirectChatMessagePayload {
				p := validPayload()
				p.Envelopes = []directmessage.MessageEnvelope{{DeviceID: validDeviceID, Ciphertext: maxCiphertext}}
				return p
			}(),
		},
		{
			name: "optional_fields_populated",
			payload: func() directmessage.DirectChatMessagePayload {
				p := validPayload()
				p.ReplyToMessageID = validReplyToMsgID
				p.IsForward = true
				return p
			}(),
		},
		{
			name: "companion_only_envelope_is_valid",
			payload: func() directmessage.DirectChatMessagePayload {
				p := validPayload()
				p.Envelopes = []directmessage.MessageEnvelope{{
					IsSenderCompanion: true,
					DeviceID:          validDeviceID,
					Ciphertext:        "YWJj",
				}}
				return p
			}(),
		},
	}

	for _, ty := range allTypes {
		p := validPayload()
		p.MessageType = ty
		cases = append(cases, struct {
			name    string
			payload directmessage.DirectChatMessagePayload
		}{"message_type_" + string(ty), p})
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			assert.NoError(t, svc.Validate(tc.payload, validSenderUser))
		})
	}
}

func TestUnit_SelfChat_CompanionOnlyEnvelopes_OK(t *testing.T) {
	svc := directmessagevalidator.NewService()
	p := validPayload()
	p.ReceiverUserID = validSenderUser
	p.Envelopes = []directmessage.MessageEnvelope{{
		IsSenderCompanion: true,
		DeviceID:          validDeviceID,
		Ciphertext:        "YWJj",
	}}
	assert.NoError(t, svc.Validate(p, validSenderUser))
}

func TestUnit_SelfChat_ReceiverEnvelope_Rejected(t *testing.T) {
	svc := directmessagevalidator.NewService()
	p := validPayload()
	p.ReceiverUserID = validSenderUser
	p.Envelopes = []directmessage.MessageEnvelope{
		{IsSenderCompanion: true, DeviceID: validDeviceID, Ciphertext: "YWJj"},
		{IsSenderCompanion: false, DeviceID: "018f1234-5678-7890-abcd-ef1234567895", Ciphertext: "YWJj"},
	}
	err := svc.Validate(p, validSenderUser)
	require.Error(t, err)
	assert.ErrorContains(t, err, "envelopes[1].isSenderCompanion: must be true for self chat")
}

func TestUnit_InvalidCommonFields_ReturnError(t *testing.T) {
	svc := directmessagevalidator.NewService()

	cases := []struct {
		name     string
		mutate   func(*directmessage.DirectChatMessagePayload)
		contains []string
	}{
		{
			name:     "empty_message_id",
			mutate:   func(p *directmessage.DirectChatMessagePayload) { p.MessageID = "" },
			contains: []string{"messageId: required"},
		},
		{
			name:     "invalid_message_id",
			mutate:   func(p *directmessage.DirectChatMessagePayload) { p.MessageID = "not-uuid" },
			contains: []string{"messageId: must be a valid uuidv7"},
		},
		{
			name:     "empty_message_type",
			mutate:   func(p *directmessage.DirectChatMessagePayload) { p.MessageType = "" },
			contains: []string{"messageType: required"},
		},
		{
			name:     "invalid_message_type_enum",
			mutate:   func(p *directmessage.DirectChatMessagePayload) { p.MessageType = "bogus" },
			contains: []string{"messageType: invalid-enum"},
		},
		{
			name:     "empty_chat_id",
			mutate:   func(p *directmessage.DirectChatMessagePayload) { p.ChatID = "" },
			contains: []string{"chatId: required"},
		},
		{
			name:     "chat_id_below_min",
			mutate:   func(p *directmessage.DirectChatMessagePayload) { p.ChatID = strings.Repeat("a", chatid.MinLen-1) },
			contains: []string{"chatId: below minimum length of 20"},
		},
		{
			name:     "zero_timestamp",
			mutate:   func(p *directmessage.DirectChatMessagePayload) { p.Timestamp = 0 },
			contains: []string{"timestamp: required"},
		},
		{
			name:     "empty_receiver_user_id",
			mutate:   func(p *directmessage.DirectChatMessagePayload) { p.ReceiverUserID = "" },
			contains: []string{"receiverUserId: required"},
		},
		{
			name:     "invalid_receiver_user_id",
			mutate:   func(p *directmessage.DirectChatMessagePayload) { p.ReceiverUserID = "bad" },
			contains: []string{"receiverUserId: must be a valid uuidv7"},
		},
		{
			name:     "invalid_reply_to_message_id",
			mutate:   func(p *directmessage.DirectChatMessagePayload) { p.ReplyToMessageID = "bad" },
			contains: []string{"replyToMessageId: must be a valid uuidv7"},
		},
		{
			name: "all_common_fields_missing",
			mutate: func(p *directmessage.DirectChatMessagePayload) {
				p.MessageID = ""
				p.MessageType = ""
				p.ChatID = ""
				p.Timestamp = 0
				p.ReceiverUserID = ""
			},
			contains: []string{
				"messageId: required",
				"messageType: required",
				"chatId: required",
				"timestamp: required",
				"receiverUserId: required",
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			p := validPayload()
			tc.mutate(&p)
			err := svc.Validate(p, validSenderUser)
			require.Error(t, err)
			for _, want := range tc.contains {
				assert.ErrorContains(t, err, want)
			}
		})
	}
}

func TestUnit_InvalidEnvelopes_ReturnError(t *testing.T) {
	svc := directmessagevalidator.NewService()

	overMaxCiphertext := base64.StdEncoding.EncodeToString([]byte(strings.Repeat("x", domainciphertext.MaxLen)))

	cases := []struct {
		name     string
		mutate   func(*directmessage.DirectChatMessagePayload)
		contains []string
	}{
		{
			name:     "nil_envelopes",
			mutate:   func(p *directmessage.DirectChatMessagePayload) { p.Envelopes = nil },
			contains: []string{"envelopes: required and must be non-empty"},
		},
		{
			name:     "empty_envelopes",
			mutate:   func(p *directmessage.DirectChatMessagePayload) { p.Envelopes = []directmessage.MessageEnvelope{} },
			contains: []string{"envelopes: required and must be non-empty"},
		},
		{
			name: "over_max_envelopes",
			mutate: func(p *directmessage.DirectChatMessagePayload) {
				p.Envelopes = repeatEnvelopes(directmessage.MaxEnvelopesPerMessage + 1)
			},
			contains: []string{"envelopes: count exceeds maximum of 5"},
		},
		{
			name: "envelope_missing_device_id",
			mutate: func(p *directmessage.DirectChatMessagePayload) {
				p.Envelopes = []directmessage.MessageEnvelope{{Ciphertext: "YWJj"}}
			},
			contains: []string{"envelopes[0].deviceId: required"},
		},
		{
			name: "invalid_device_id",
			mutate: func(p *directmessage.DirectChatMessagePayload) {
				p.Envelopes = []directmessage.MessageEnvelope{{DeviceID: "bad", Ciphertext: "YWJj"}}
			},
			contains: []string{"envelopes[0].deviceId: must be a valid uuidv7"},
		},
		{
			name: "envelope_missing_ciphertext",
			mutate: func(p *directmessage.DirectChatMessagePayload) {
				p.Envelopes = []directmessage.MessageEnvelope{{DeviceID: validDeviceID}}
			},
			contains: []string{"envelopes[0].ciphertext: required"},
		},
		{
			name: "invalid_ciphertext_base64",
			mutate: func(p *directmessage.DirectChatMessagePayload) {
				p.Envelopes = []directmessage.MessageEnvelope{{DeviceID: validDeviceID, Ciphertext: "@@@not-base64@@@"}}
			},
			contains: []string{"envelopes[0].ciphertext: invalid-base64"},
		},
		{
			name: "ciphertext_over_max_length",
			mutate: func(p *directmessage.DirectChatMessagePayload) {
				p.Envelopes = []directmessage.MessageEnvelope{{DeviceID: validDeviceID, Ciphertext: overMaxCiphertext}}
			},
			contains: []string{"envelopes[0].ciphertext: exceeds maximum length of 65536"},
		},
		{
			name: "envelope_both_missing",
			mutate: func(p *directmessage.DirectChatMessagePayload) {
				p.Envelopes = []directmessage.MessageEnvelope{{}}
			},
			contains: []string{"envelopes[0].deviceId: required", "envelopes[0].ciphertext: required"},
		},
		{
			name: "over_cap_and_structural_surface_together",
			mutate: func(p *directmessage.DirectChatMessagePayload) {
				env := repeatEnvelopes(directmessage.MaxEnvelopesPerMessage + 1)
				env[4] = directmessage.MessageEnvelope{}
				p.Envelopes = env
			},
			contains: []string{
				"envelopes: count exceeds maximum of 5",
				"envelopes[4].deviceId: required",
				"envelopes[4].ciphertext: required",
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			p := validPayload()
			tc.mutate(&p)
			err := svc.Validate(p, validSenderUser)
			require.Error(t, err)
			for _, want := range tc.contains {
				assert.ErrorContains(t, err, want)
			}
		})
	}
}

func TestUnit_CommonFailureGatesEnvelopeLayer_ReturnsOnlyCommonError(t *testing.T) {
	svc := directmessagevalidator.NewService()

	p := validPayload()
	p.ChatID = ""
	p.Envelopes = nil

	err := svc.Validate(p, validSenderUser)
	require.Error(t, err)
	assert.ErrorContains(t, err, "chatId: required")
	assert.NotContains(t, err.Error(), "envelopes")
}

func TestUnit_ConcurrentValidate_IsRaceFree(t *testing.T) {
	svc := directmessagevalidator.NewService()
	p := validPayload()

	done := make(chan struct{})
	for i := 0; i < 8; i++ {
		go func() {
			defer func() { done <- struct{}{} }()
			for j := 0; j < 100; j++ {
				_ = svc.Validate(p, validSenderUser)
			}
		}()
	}
	for i := 0; i < 8; i++ {
		<-done
	}

	bad := validPayload()
	bad.MessageID = ""
	assert.True(t, strings.Contains(svc.Validate(bad, validSenderUser).Error(), "messageId"))
}
