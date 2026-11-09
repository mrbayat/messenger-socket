package pinchat_test

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"socket-gateway-service/internal/domain/chat/chatid"
	"socket-gateway-service/internal/domain/chat/pinchat"
)

const validChatID = "chat-0000000000000000000001"

func TestPinChatSync_Validate_Valid(t *testing.T) {
	require.NoError(t, (pinchat.PinChatSyncPayload{ChatID: validChatID, Pinned: true}).Validate())
	require.NoError(t, (pinchat.PinChatSyncPayload{ChatID: validChatID, Pinned: false}).Validate())
}

func TestPinChatSync_Validate_Invalid(t *testing.T) {
	cases := []struct {
		name     string
		payload  pinchat.PinChatSyncPayload
		contains []string
	}{
		{"empty chatId", pinchat.PinChatSyncPayload{}, []string{"chatId: required"}},
		{
			name:     "chatId too short",
			payload:  pinchat.PinChatSyncPayload{ChatID: strings.Repeat("a", chatid.MinLen-1)},
			contains: []string{"chatId:"},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := tc.payload.Validate()
			require.Error(t, err)
			for _, want := range tc.contains {
				assert.ErrorContains(t, err, want)
			}
		})
	}
}
