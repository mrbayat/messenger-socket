package directmessagevalidator_test

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"socket-gateway-service/internal/application/service/directmessagevalidator"
	"socket-gateway-service/internal/domain/chat"
	"socket-gateway-service/internal/domain/chat/directmessage"
)

// validEnvelope returns a structurally valid single envelope.
func validEnvelope() directmessage.MessageEnvelope {
	return directmessage.MessageEnvelope{
		IsSenderCompanion: false,
		DeviceID:          "device-1",
		Ciphertext:        "cipher-1",
	}
}

// validPayload returns a structurally valid DIRECT_MESSAGE_SEND payload.
func validPayload() directmessage.DirectChatMessagePayload {
	return directmessage.DirectChatMessagePayload{
		MessageID:      "msg-1",
		MessageType:    chat.MessageTypeText,
		ChatID:         "chat-1",
		Timestamp:      1_700_000_000,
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
	svc := directmessagevalidator.NewService()

	allTypes := []chat.MessageType{
		chat.MessageTypeText,
		chat.MessageTypeImage,
		chat.MessageTypeVideo,
		chat.MessageTypeAudio,
		chat.MessageTypeDocument,
		chat.MessageTypeVoice,
		chat.MessageTypeLocation,
		chat.MessageTypeCameraVideo,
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
			name: "unicode_fields_are_non_empty",
			payload: func() directmessage.DirectChatMessagePayload {
				p := validPayload()
				p.MessageID = "پیام-۱"
				p.ChatID = "چت-🚀"
				p.ReceiverUserID = "用户-42"
				p.Envelopes = []directmessage.MessageEnvelope{{
					DeviceID:   "دستگاه-Ω",
					Ciphertext: "🔐🔒",
				}}
				return p
			}(),
		},
		{
			name: "optional_fields_populated",
			payload: func() directmessage.DirectChatMessagePayload {
				p := validPayload()
				p.ReplyToMessageID = "reply-99"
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
					DeviceID:          "companion-1",
					Ciphertext:        "cipher",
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
			assert.NoError(t, svc.Validate(tc.payload))
		})
	}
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
			err := svc.Validate(p)
			require.Error(t, err)
			for _, want := range tc.contains {
				assert.ErrorContains(t, err, want)
			}
		})
	}
}

func TestUnit_InvalidEnvelopes_ReturnError(t *testing.T) {
	svc := directmessagevalidator.NewService()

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
			contains: []string{"envelopes: count exceeds maximum of 6"},
		},
		{
			name: "envelope_missing_device_id",
			mutate: func(p *directmessage.DirectChatMessagePayload) {
				p.Envelopes = []directmessage.MessageEnvelope{{Ciphertext: "c"}}
			},
			contains: []string{"envelopes[0].deviceId: required"},
		},
		{
			name: "envelope_missing_ciphertext",
			mutate: func(p *directmessage.DirectChatMessagePayload) {
				p.Envelopes = []directmessage.MessageEnvelope{{DeviceID: "d"}}
			},
			contains: []string{"envelopes[0].ciphertext: required"},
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
				env[2] = directmessage.MessageEnvelope{}
				p.Envelopes = env
			},
			contains: []string{
				"envelopes: count exceeds maximum of 6",
				"envelopes[2].deviceId: required",
				"envelopes[2].ciphertext: required",
			},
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
	svc := directmessagevalidator.NewService()

	// Both common (missing chatId) and envelope (nil) violations exist,
	// but layer gating means only the common-layer error surfaces.
	p := validPayload()
	p.ChatID = ""
	p.Envelopes = nil

	err := svc.Validate(p)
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
				_ = svc.Validate(p)
			}
		}()
	}
	for i := 0; i < 8; i++ {
		<-done
	}
	// A failing case interleaved to exercise the error path concurrently.
	bad := validPayload()
	bad.MessageID = ""
	assert.True(t, strings.Contains(svc.Validate(bad).Error(), "messageId"))
}
