package directmessagedeleteforeveryonesyncvalidator_test

import (
	"encoding/base64"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"socket-gateway-service/internal/application/service/directmessagedeleteforeveryonesyncvalidator"
	"socket-gateway-service/internal/domain/chat/directmessage"
	"socket-gateway-service/internal/domain/chat/chatid"
	domainciphertext "socket-gateway-service/internal/domain/ciphertext"
)

const (
	validChatID     = "cccccccccccccccccccc"
	validReceiverID = "018f1234-5678-7890-abcd-ef1234567890"
	validDeviceID   = "018f1234-5678-7890-abcd-ef1234567891"
)

func msg() directmessage.DirectMessageDeleteForEveryoneMessage {
	return directmessage.DirectMessageDeleteForEveryoneMessage{DeviceID: validDeviceID, Ciphertext: "YWJj"}
}

func msgs(n int) []directmessage.DirectMessageDeleteForEveryoneMessage {
	out := make([]directmessage.DirectMessageDeleteForEveryoneMessage, 0, n)
	for i := 0; i < n; i++ {
		out = append(out, msg())
	}
	return out
}

func validPayload() directmessage.DirectMessageDeleteForEveryoneSyncPayload {
	return directmessage.DirectMessageDeleteForEveryoneSyncPayload{
		ChatID:     validChatID,
		ReceiverID: validReceiverID,
		Messages:   msgs(1),
	}
}

func TestUnit_ValidPayloads_ReturnNil(t *testing.T) {
	svc := directmessagedeleteforeveryonesyncvalidator.NewService()

	raw := make([]byte, (domainciphertext.MaxLen/4)*3)
	maxCiphertext := base64.StdEncoding.EncodeToString(raw)
	require.LessOrEqual(t, len(maxCiphertext), domainciphertext.MaxLen)

	cases := []struct {
		name    string
		payload directmessage.DirectMessageDeleteForEveryoneSyncPayload
	}{
		{"single_message_min_boundary", validPayload()},
		{
			name: "max_messages_boundary",
			payload: directmessage.DirectMessageDeleteForEveryoneSyncPayload{
				ChatID:     validChatID,
				ReceiverID: validReceiverID,
				Messages:   msgs(directmessage.MaxDeleteForEveryoneMessagesPerEvent),
			},
		},
		{
			name: "companion_flag_both_values_valid",
			payload: directmessage.DirectMessageDeleteForEveryoneSyncPayload{
				ChatID:     validChatID,
				ReceiverID: validReceiverID,
				Messages: []directmessage.DirectMessageDeleteForEveryoneMessage{
					{DeviceID: validDeviceID, Ciphertext: "YWJj", IsSenderCompanion: true},
					{DeviceID: "018f1234-5678-7890-abcd-ef1234567892", Ciphertext: "YWJj", IsSenderCompanion: false},
				},
			},
		},
		{
			name: "ciphertext_at_max_length",
			payload: directmessage.DirectMessageDeleteForEveryoneSyncPayload{
				ChatID:     validChatID,
				ReceiverID: validReceiverID,
				Messages:   []directmessage.DirectMessageDeleteForEveryoneMessage{{DeviceID: validDeviceID, Ciphertext: maxCiphertext}},
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			assert.NoError(t, svc.Validate(tc.payload))
		})
	}
}

func TestUnit_InvalidPayloads_ReturnError(t *testing.T) {
	svc := directmessagedeleteforeveryonesyncvalidator.NewService()

	overMaxCiphertext := base64.StdEncoding.EncodeToString([]byte(strings.Repeat("x", domainciphertext.MaxLen)))

	cases := []struct {
		name     string
		mutate   func(*directmessage.DirectMessageDeleteForEveryoneSyncPayload)
		contains []string
		absent   []string
	}{
		{
			name:     "empty_chat_id",
			mutate:   func(p *directmessage.DirectMessageDeleteForEveryoneSyncPayload) { p.ChatID = "" },
			contains: []string{"chatId: required"},
		},
		{
			name:     "chat_id_below_min",
			mutate:   func(p *directmessage.DirectMessageDeleteForEveryoneSyncPayload) { p.ChatID = strings.Repeat("a", chatid.MinLen-1) },
			contains: []string{"chatId: below minimum length of 20"},
		},
		{
			name:     "empty_receiver_id",
			mutate:   func(p *directmessage.DirectMessageDeleteForEveryoneSyncPayload) { p.ReceiverID = "" },
			contains: []string{"receiverId: required"},
		},
		{
			name:     "invalid_receiver_id",
			mutate:   func(p *directmessage.DirectMessageDeleteForEveryoneSyncPayload) { p.ReceiverID = "not-uuid" },
			contains: []string{"receiverId: must be a valid uuidv7"},
		},
		{
			name:     "nil_messages",
			mutate:   func(p *directmessage.DirectMessageDeleteForEveryoneSyncPayload) { p.Messages = nil },
			contains: []string{"messages: required and must be non-empty"},
			absent:   []string{"messages[0]"},
		},
		{
			name: "empty_messages",
			mutate: func(p *directmessage.DirectMessageDeleteForEveryoneSyncPayload) {
				p.Messages = []directmessage.DirectMessageDeleteForEveryoneMessage{}
			},
			contains: []string{"messages: required and must be non-empty"},
		},
		{
			name: "all_top_level_missing_and_empty_messages",
			mutate: func(p *directmessage.DirectMessageDeleteForEveryoneSyncPayload) {
				p.ChatID = ""
				p.ReceiverID = ""
				p.Messages = nil
			},
			contains: []string{"chatId: required", "receiverId: required", "messages: required and must be non-empty"},
		},
		{
			name: "over_max_messages",
			mutate: func(p *directmessage.DirectMessageDeleteForEveryoneSyncPayload) {
				p.Messages = msgs(directmessage.MaxDeleteForEveryoneMessagesPerEvent + 1)
			},
			contains: []string{"messages: count exceeds maximum of 5"},
		},
		{
			name: "missing_device_id",
			mutate: func(p *directmessage.DirectMessageDeleteForEveryoneSyncPayload) {
				p.Messages = []directmessage.DirectMessageDeleteForEveryoneMessage{{Ciphertext: "YWJj"}}
			},
			contains: []string{"messages[0].deviceId: required"},
		},
		{
			name: "invalid_device_id",
			mutate: func(p *directmessage.DirectMessageDeleteForEveryoneSyncPayload) {
				p.Messages = []directmessage.DirectMessageDeleteForEveryoneMessage{{DeviceID: "bad", Ciphertext: "YWJj"}}
			},
			contains: []string{"messages[0].deviceId: must be a valid uuidv7"},
		},
		{
			name: "missing_ciphertext",
			mutate: func(p *directmessage.DirectMessageDeleteForEveryoneSyncPayload) {
				p.Messages = []directmessage.DirectMessageDeleteForEveryoneMessage{{DeviceID: validDeviceID}}
			},
			contains: []string{"messages[0].ciphertext: required"},
		},
		{
			name: "invalid_ciphertext_base64",
			mutate: func(p *directmessage.DirectMessageDeleteForEveryoneSyncPayload) {
				p.Messages = []directmessage.DirectMessageDeleteForEveryoneMessage{{DeviceID: validDeviceID, Ciphertext: "@@@not-base64@@@"}}
			},
			contains: []string{"messages[0].ciphertext: invalid-base64"},
		},
		{
			name: "ciphertext_over_max_length",
			mutate: func(p *directmessage.DirectMessageDeleteForEveryoneSyncPayload) {
				p.Messages = []directmessage.DirectMessageDeleteForEveryoneMessage{{DeviceID: validDeviceID, Ciphertext: overMaxCiphertext}}
			},
			contains: []string{"messages[0].ciphertext: exceeds maximum length of 65536"},
		},
		{
			name: "over_cap_and_structural_together",
			mutate: func(p *directmessage.DirectMessageDeleteForEveryoneSyncPayload) {
				m := msgs(directmessage.MaxDeleteForEveryoneMessagesPerEvent + 1)
				m[0] = directmessage.DirectMessageDeleteForEveryoneMessage{}
				p.Messages = m
			},
			contains: []string{"messages: count exceeds maximum of 5", "messages[0].deviceId: required", "messages[0].ciphertext: required"},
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
			for _, no := range tc.absent {
				assert.NotContains(t, err.Error(), no)
			}
		})
	}
}
