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
	validChatIDDeleteForMeSync   = "cccccccccccccccccccc"
	validDeviceIDDeleteForMeSync = "018f1234-5678-7890-abcd-ef1234567890"
)

func msgDeleteForMeSync() directmessage.DirectMessageDeleteForMeMessage {
	return directmessage.DirectMessageDeleteForMeMessage{DeviceID: validDeviceIDDeleteForMeSync, Ciphertext: "YWJj"}
}

func msgsDeleteForMeSync(n int) []directmessage.DirectMessageDeleteForMeMessage {
	out := make([]directmessage.DirectMessageDeleteForMeMessage, 0, n)
	for i := 0; i < n; i++ {
		out = append(out, msgDeleteForMeSync())
	}
	return out
}

func validPayloadDeleteForMeSync() directmessage.DirectMessageDeleteForMeSyncPayload {
	return directmessage.DirectMessageDeleteForMeSyncPayload{
		ChatID:   validChatIDDeleteForMeSync,
		Messages: msgsDeleteForMeSync(1),
	}
}

func TestDeleteForMeSync_Unit_ValidPayloads_ReturnNil(t *testing.T) {

	raw := make([]byte, (domainciphertext.MaxLen/4)*3)
	maxCiphertext := base64.StdEncoding.EncodeToString(raw)
	require.LessOrEqual(t, len(maxCiphertext), domainciphertext.MaxLen)

	cases := []struct {
		name    string
		payload directmessage.DirectMessageDeleteForMeSyncPayload
	}{
		{"single_message_min_boundary", validPayloadDeleteForMeSync()},
		{
			name: "max_messages_boundary",
			payload: directmessage.DirectMessageDeleteForMeSyncPayload{
				ChatID:   validChatIDDeleteForMeSync,
				Messages: msgsDeleteForMeSync(directmessage.MaxDeleteForMeMessagesPerEvent),
			},
		},
		{
			name: "ciphertext_at_max_length",
			payload: directmessage.DirectMessageDeleteForMeSyncPayload{
				ChatID:   validChatIDDeleteForMeSync,
				Messages: []directmessage.DirectMessageDeleteForMeMessage{{DeviceID: validDeviceIDDeleteForMeSync, Ciphertext: maxCiphertext}},
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			assert.NoError(t, tc.payload.Validate())
		})
	}
}

func TestDeleteForMeSync_Unit_InvalidPayloads_ReturnError(t *testing.T) {

	overMaxCiphertext := base64.StdEncoding.EncodeToString([]byte(strings.Repeat("x", domainciphertext.MaxLen)))

	cases := []struct {
		name     string
		mutate   func(*directmessage.DirectMessageDeleteForMeSyncPayload)
		contains []string
		absent   []string
	}{
		{
			name:     "empty_chat_id",
			mutate:   func(p *directmessage.DirectMessageDeleteForMeSyncPayload) { p.ChatID = "" },
			contains: []string{"chatId: required"},
		},
		{
			name: "chat_id_below_min",
			mutate: func(p *directmessage.DirectMessageDeleteForMeSyncPayload) {
				p.ChatID = strings.Repeat("a", chatid.MinLen-1)
			},
			contains: []string{"chatId: below minimum length of 20"},
		},
		{
			name:     "nil_messages",
			mutate:   func(p *directmessage.DirectMessageDeleteForMeSyncPayload) { p.Messages = nil },
			contains: []string{"messages: required and must be non-empty"},
		},
		{
			name: "empty_messages",
			mutate: func(p *directmessage.DirectMessageDeleteForMeSyncPayload) {
				p.Messages = []directmessage.DirectMessageDeleteForMeMessage{}
			},
			contains: []string{"messages: required and must be non-empty"},
		},
		{
			name: "empty_chat_id_and_empty_messages",
			mutate: func(p *directmessage.DirectMessageDeleteForMeSyncPayload) {
				p.ChatID = ""
				p.Messages = nil
			},
			contains: []string{"chatId: required", "messages: required and must be non-empty"},
		},
		{
			name: "over_max_messages",
			mutate: func(p *directmessage.DirectMessageDeleteForMeSyncPayload) {
				p.Messages = msgsDeleteForMeSync(directmessage.MaxDeleteForMeMessagesPerEvent + 1)
			},
			contains: []string{"messages: count exceeds maximum of 2"},
		},
		{
			name: "missing_device_id",
			mutate: func(p *directmessage.DirectMessageDeleteForMeSyncPayload) {
				p.Messages = []directmessage.DirectMessageDeleteForMeMessage{{Ciphertext: "YWJj"}}
			},
			contains: []string{"messages[0].deviceId: required"},
		},
		{
			name: "invalid_device_id",
			mutate: func(p *directmessage.DirectMessageDeleteForMeSyncPayload) {
				p.Messages = []directmessage.DirectMessageDeleteForMeMessage{{DeviceID: "bad", Ciphertext: "YWJj"}}
			},
			contains: []string{"messages[0].deviceId: must be a valid uuidv7"},
		},
		{
			name: "missing_ciphertext",
			mutate: func(p *directmessage.DirectMessageDeleteForMeSyncPayload) {
				p.Messages = []directmessage.DirectMessageDeleteForMeMessage{{DeviceID: validDeviceIDDeleteForMeSync}}
			},
			contains: []string{"messages[0].ciphertext: required"},
		},
		{
			name: "invalid_ciphertext_base64",
			mutate: func(p *directmessage.DirectMessageDeleteForMeSyncPayload) {
				p.Messages = []directmessage.DirectMessageDeleteForMeMessage{{DeviceID: validDeviceIDDeleteForMeSync, Ciphertext: "@@@not-base64@@@"}}
			},
			contains: []string{"messages[0].ciphertext: invalid-base64"},
		},
		{
			name: "ciphertext_over_max_length",
			mutate: func(p *directmessage.DirectMessageDeleteForMeSyncPayload) {
				p.Messages = []directmessage.DirectMessageDeleteForMeMessage{{DeviceID: validDeviceIDDeleteForMeSync, Ciphertext: overMaxCiphertext}}
			},
			contains: []string{"messages[0].ciphertext: exceeds maximum length of 65536"},
		},
		{
			name: "over_cap_and_structural_together",
			mutate: func(p *directmessage.DirectMessageDeleteForMeSyncPayload) {
				m := msgsDeleteForMeSync(directmessage.MaxDeleteForMeMessagesPerEvent + 1)
				m[1] = directmessage.DirectMessageDeleteForMeMessage{}
				p.Messages = m
			},
			contains: []string{"messages: count exceeds maximum of 2", "messages[1].deviceId: required", "messages[1].ciphertext: required"},
		},
		{
			name: "empty_messages_emits_no_per_item_noise",
			mutate: func(p *directmessage.DirectMessageDeleteForMeSyncPayload) {
				p.Messages = nil
			},
			contains: []string{"messages: required and must be non-empty"},
			absent:   []string{"messages[0]"},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			p := validPayloadDeleteForMeSync()
			tc.mutate(&p)
			err := p.Validate()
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
