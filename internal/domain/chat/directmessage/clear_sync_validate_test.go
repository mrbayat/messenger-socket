package directmessage_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"socket-gateway-service/internal/domain/chat/directmessage"
)

const validChatIDClearSync = "chat-0123456789abcdef"

func TestClearSync_Unit_ValidPayload_ReturnsNil(t *testing.T) {

	assert.NoError(t, (directmessage.DirectMessageClearSyncPayload{ChatID: validChatIDClearSync}).Validate())
}

func TestClearSync_Unit_InvalidPayloads_ReturnError(t *testing.T) {

	cases := []struct {
		name     string
		payload  directmessage.DirectMessageClearSyncPayload
		contains string
	}{
		{"missing_chat_id", directmessage.DirectMessageClearSyncPayload{}, "chatId:"},
		{"short_chat_id", directmessage.DirectMessageClearSyncPayload{ChatID: "c1"}, "chatId: below minimum length"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := tc.payload.Validate()
			require.Error(t, err)
			assert.ErrorContains(t, err, tc.contains)
		})
	}
}
