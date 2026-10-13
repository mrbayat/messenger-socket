package directmessagedeletechatsyncvalidator_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"socket-gateway-service/internal/application/service/directmessagedeletechatsyncvalidator"
	"socket-gateway-service/internal/domain/chat/directmessage"
)

const validChatID = "chat-0123456789abcdef"

func TestUnit_ValidPayload_ReturnsNil(t *testing.T) {
	svc := directmessagedeletechatsyncvalidator.NewService()

	assert.NoError(t, svc.Validate(directmessage.DirectMessageDeleteChatSyncPayload{ChatID: validChatID}))
}

func TestUnit_InvalidPayloads_ReturnError(t *testing.T) {
	svc := directmessagedeletechatsyncvalidator.NewService()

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
			err := svc.Validate(tc.payload)
			require.Error(t, err)
			assert.ErrorContains(t, err, tc.contains)
		})
	}
}
