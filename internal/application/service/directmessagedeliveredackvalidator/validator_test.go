package directmessagedeliveredackvalidator_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"socket-gateway-service/internal/application/service/directmessagedeliveredackvalidator"
	"socket-gateway-service/internal/domain/chat/directmessage"
)

func validPayload() directmessage.DirectChatDeliveredAckPayload {
	return directmessage.DirectChatDeliveredAckPayload{
		ChatID:     "chat-1",
		SenderID:   "sender-1",
		MessageIDs: []string{"m1", "m2"},
	}
}

func ids(n int) []string {
	out := make([]string, 0, n)
	for i := 0; i < n; i++ {
		out = append(out, "m")
	}
	return out
}

func TestUnit_ValidPayloads_ReturnNil(t *testing.T) {
	svc := directmessagedeliveredackvalidator.NewService()

	cases := []struct {
		name    string
		payload directmessage.DirectChatDeliveredAckPayload
	}{
		{"baseline", validPayload()},
		{
			name: "single_message_id_boundary",
			payload: func() directmessage.DirectChatDeliveredAckPayload {
				p := validPayload()
				p.MessageIDs = []string{"only"}
				return p
			}(),
		},
		{
			name: "max_batch_boundary",
			payload: func() directmessage.DirectChatDeliveredAckPayload {
				p := validPayload()
				p.MessageIDs = ids(directmessagedeliveredackvalidator.MaxBatchSize)
				return p
			}(),
		},
		{
			name: "unicode_ids",
			payload: func() directmessage.DirectChatDeliveredAckPayload {
				p := validPayload()
				p.ChatID = "چت-🚀"
				p.SenderID = "用户"
				p.MessageIDs = []string{"پیام-۱", "🔐"}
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

func TestUnit_InvalidPayloads_ReturnError(t *testing.T) {
	svc := directmessagedeliveredackvalidator.NewService()

	cases := []struct {
		name     string
		mutate   func(*directmessage.DirectChatDeliveredAckPayload)
		contains []string
	}{
		{"empty_chat_id", func(p *directmessage.DirectChatDeliveredAckPayload) { p.ChatID = "" }, []string{"chatId: required"}},
		{"empty_sender_id", func(p *directmessage.DirectChatDeliveredAckPayload) { p.SenderID = "" }, []string{"senderId: required"}},
		{"nil_message_ids", func(p *directmessage.DirectChatDeliveredAckPayload) { p.MessageIDs = nil }, []string{"messageIds: required (non-empty)"}},
		{"empty_message_ids", func(p *directmessage.DirectChatDeliveredAckPayload) {
			p.MessageIDs = []string{}
		}, []string{"messageIds: required (non-empty)"}},
		{
			name: "over_max_batch",
			mutate: func(p *directmessage.DirectChatDeliveredAckPayload) {
				p.MessageIDs = ids(directmessagedeliveredackvalidator.MaxBatchSize + 1)
			},
			contains: []string{"messageIds: too many"},
		},
		{
			name: "empty_id_within_batch",
			mutate: func(p *directmessage.DirectChatDeliveredAckPayload) {
				p.MessageIDs = []string{"ok", "", "ok2"}
			},
			contains: []string{"messageIds[1]: empty"},
		},
		{
			name: "multiple_empty_ids_within_batch",
			mutate: func(p *directmessage.DirectChatDeliveredAckPayload) {
				p.MessageIDs = []string{"", "ok", ""}
			},
			contains: []string{"messageIds[0]: empty", "messageIds[2]: empty"},
		},
		{
			name: "all_fields_invalid",
			mutate: func(p *directmessage.DirectChatDeliveredAckPayload) {
				p.ChatID = ""
				p.SenderID = ""
				p.MessageIDs = nil
			},
			contains: []string{"chatId: required", "senderId: required", "messageIds: required (non-empty)"},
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

func TestUnit_OverCapBatch_SkipsPerItemChecks(t *testing.T) {
	svc := directmessagedeliveredackvalidator.NewService()
	// Over-cap batch has an empty id; the switch routes to the cap branch
	// only, so per-item "empty" violations are NOT reported.
	p := validPayload()
	over := ids(directmessagedeliveredackvalidator.MaxBatchSize + 1)
	over[0] = ""
	p.MessageIDs = over

	err := svc.Validate(p)
	require.Error(t, err)
	assert.ErrorContains(t, err, "messageIds: too many")
	assert.NotContains(t, err.Error(), "empty")
}
