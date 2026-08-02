package directmessagedeleteforeveryonesyncvalidator_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"socket-gateway-service/internal/application/service/directmessagedeleteforeveryonesyncvalidator"
	"socket-gateway-service/internal/domain/chat/directmessage"
)

func msg() directmessage.DirectMessageDeleteForEveryoneMessage {
	return directmessage.DirectMessageDeleteForEveryoneMessage{DeviceID: "device-1", Ciphertext: "cipher-1"}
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
		ChatID:     "chat-1",
		ReceiverID: "receiver-1",
		Messages:   msgs(1),
	}
}

func TestUnit_ValidPayloads_ReturnNil(t *testing.T) {
	svc := directmessagedeleteforeveryonesyncvalidator.NewService()

	cases := []struct {
		name    string
		payload directmessage.DirectMessageDeleteForEveryoneSyncPayload
	}{
		{"single_message_min_boundary", validPayload()},
		{
			name: "max_messages_boundary",
			payload: directmessage.DirectMessageDeleteForEveryoneSyncPayload{
				ChatID:     "chat-1",
				ReceiverID: "receiver-1",
				Messages:   msgs(directmessage.MaxDeleteForEveryoneMessagesPerEvent),
			},
		},
		{
			name: "companion_flag_both_values_valid",
			payload: directmessage.DirectMessageDeleteForEveryoneSyncPayload{
				ChatID:     "chat-1",
				ReceiverID: "receiver-1",
				Messages: []directmessage.DirectMessageDeleteForEveryoneMessage{
					{DeviceID: "d1", Ciphertext: "c1", IsSenderCompanion: true},
					{DeviceID: "d2", Ciphertext: "c2", IsSenderCompanion: false},
				},
			},
		},
		{
			name: "unicode_fields",
			payload: directmessage.DirectMessageDeleteForEveryoneSyncPayload{
				ChatID:     "چت-🚀",
				ReceiverID: "用户",
				Messages:   []directmessage.DirectMessageDeleteForEveryoneMessage{{DeviceID: "دستگاه", Ciphertext: "🔐"}},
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

	cases := []struct {
		name     string
		mutate   func(*directmessage.DirectMessageDeleteForEveryoneSyncPayload)
		contains []string
		absent   []string
	}{
		{"empty_chat_id", func(p *directmessage.DirectMessageDeleteForEveryoneSyncPayload) { p.ChatID = "" }, []string{"chatId: required"}, nil},
		{"empty_receiver_id", func(p *directmessage.DirectMessageDeleteForEveryoneSyncPayload) { p.ReceiverID = "" }, []string{"receiverId: required"}, nil},
		{"nil_messages", func(p *directmessage.DirectMessageDeleteForEveryoneSyncPayload) { p.Messages = nil }, []string{"messages: required and must be non-empty"}, []string{"messages[0]"}},
		{"empty_messages", func(p *directmessage.DirectMessageDeleteForEveryoneSyncPayload) {
			p.Messages = []directmessage.DirectMessageDeleteForEveryoneMessage{}
		}, []string{"messages: required and must be non-empty"}, nil},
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
			contains: []string{"messages: count exceeds maximum of 6"},
		},
		{
			name: "missing_device_id",
			mutate: func(p *directmessage.DirectMessageDeleteForEveryoneSyncPayload) {
				p.Messages = []directmessage.DirectMessageDeleteForEveryoneMessage{{Ciphertext: "c"}}
			},
			contains: []string{"messages[0].deviceId: required"},
		},
		{
			name: "missing_ciphertext",
			mutate: func(p *directmessage.DirectMessageDeleteForEveryoneSyncPayload) {
				p.Messages = []directmessage.DirectMessageDeleteForEveryoneMessage{{DeviceID: "d"}}
			},
			contains: []string{"messages[0].ciphertext: required"},
		},
		{
			name: "over_cap_and_structural_together",
			mutate: func(p *directmessage.DirectMessageDeleteForEveryoneSyncPayload) {
				m := msgs(directmessage.MaxDeleteForEveryoneMessagesPerEvent + 1)
				m[0] = directmessage.DirectMessageDeleteForEveryoneMessage{}
				p.Messages = m
			},
			contains: []string{"messages: count exceeds maximum of 6", "messages[0].deviceId: required", "messages[0].ciphertext: required"},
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
