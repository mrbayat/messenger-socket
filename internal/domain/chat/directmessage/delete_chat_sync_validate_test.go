package directmessage_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"socket-gateway-service/internal/domain/chat/directmessage"
)

const validChatIDDeleteChatSync = "chat-0123456789abcdef"

func TestDeleteChatSync_Unit_ValidPayload_ReturnsNil(t *testing.T) {

	assert.NoError(t, (directmessage.DirectMessageDeleteChatSyncPayload{ChatID: validChatIDDeleteChatSync}).Validate())
}

func TestDeleteChatSync_Unit_InvalidPayloads_ReturnError(t *testing.T) {

	cases := []struct {
		name     string
		payload  directmessage.DirectMessageDeleteChatSyncPayload
		contains string
	}{
		{"missing_chat_id", directmessage.DirectMessageDeleteChatSyncPayload{}, "chatId:"},
		{"short_chat_id", directmessage.DirectMessageDeleteChatSyncPayload{ChatID: "c1"}, "chatId: below minimum length"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := tc.payload.Validate()
			require.Error(t, err)
			assert.ErrorContains(t, err, tc.contains)
		})
	}
}
