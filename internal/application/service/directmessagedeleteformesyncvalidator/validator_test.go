package directmessagedeleteformesyncvalidator_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"socket-gateway-service/internal/application/service/directmessagedeleteformesyncvalidator"
	"socket-gateway-service/internal/domain/chat/directmessage"
)

func msg() directmessage.DirectMessageDeleteForMeMessage {
	return directmessage.DirectMessageDeleteForMeMessage{DeviceID: "device-1", Ciphertext: "cipher-1"}
}

func msgs(n int) []directmessage.DirectMessageDeleteForMeMessage {
	out := make([]directmessage.DirectMessageDeleteForMeMessage, 0, n)
	for i := 0; i < n; i++ {
		out = append(out, msg())
	}
	return out
}

func validPayload() directmessage.DirectMessageDeleteForMeSyncPayload {
	return directmessage.DirectMessageDeleteForMeSyncPayload{
		ChatID:   "chat-1",
		Messages: msgs(1),
	}
}

func TestUnit_ValidPayloads_ReturnNil(t *testing.T) {
	svc := directmessagedeleteformesyncvalidator.NewService()

	cases := []struct {
		name    string
		payload directmessage.DirectMessageDeleteForMeSyncPayload
	}{
		{"single_message_min_boundary", validPayload()},
		{
			name: "max_messages_boundary",
			payload: directmessage.DirectMessageDeleteForMeSyncPayload{
				ChatID:   "chat-1",
				Messages: msgs(directmessage.MaxDeleteForMeMessagesPerEvent),
			},
		},
		{
			name: "unicode_fields",
			payload: directmessage.DirectMessageDeleteForMeSyncPayload{
				ChatID:   "چت-🚀",
				Messages: []directmessage.DirectMessageDeleteForMeMessage{{DeviceID: "دستگاه", Ciphertext: "🔐"}},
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
	svc := directmessagedeleteformesyncvalidator.NewService()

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
			name:     "nil_messages",
			mutate:   func(p *directmessage.DirectMessageDeleteForMeSyncPayload) { p.Messages = nil },
			contains: []string{"messages: required and must be non-empty"},
		},
		{
			name:     "empty_messages",
			mutate:   func(p *directmessage.DirectMessageDeleteForMeSyncPayload) { p.Messages = []directmessage.DirectMessageDeleteForMeMessage{} },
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
				p.Messages = msgs(directmessage.MaxDeleteForMeMessagesPerEvent + 1)
			},
			contains: []string{"messages: count exceeds maximum of 6"},
		},
		{
			name: "missing_device_id",
			mutate: func(p *directmessage.DirectMessageDeleteForMeSyncPayload) {
				p.Messages = []directmessage.DirectMessageDeleteForMeMessage{{Ciphertext: "c"}}
			},
			contains: []string{"messages[0].deviceId: required"},
		},
		{
			name: "missing_ciphertext",
			mutate: func(p *directmessage.DirectMessageDeleteForMeSyncPayload) {
				p.Messages = []directmessage.DirectMessageDeleteForMeMessage{{DeviceID: "d"}}
			},
			contains: []string{"messages[0].ciphertext: required"},
		},
		{
			name: "over_cap_and_structural_together",
			mutate: func(p *directmessage.DirectMessageDeleteForMeSyncPayload) {
				m := msgs(directmessage.MaxDeleteForMeMessagesPerEvent + 1)
				m[3] = directmessage.DirectMessageDeleteForMeMessage{}
				p.Messages = m
			},
			contains: []string{"messages: count exceeds maximum of 6", "messages[3].deviceId: required", "messages[3].ciphertext: required"},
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
