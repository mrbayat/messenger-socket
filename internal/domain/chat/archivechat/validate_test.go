package archivechat_test

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"socket-gateway-service/internal/domain/chat/archivechat"
	"socket-gateway-service/internal/domain/chat/chatid"
)

const validChatID = "chat-0000000000000000000001"

func TestArchiveChatSync_Validate_Valid(t *testing.T) {
	require.NoError(t, (archivechat.ArchiveChatSyncPayload{ChatID: validChatID, Archived: true}).Validate())
	require.NoError(t, (archivechat.ArchiveChatSyncPayload{ChatID: validChatID, Archived: false}).Validate())
}

func TestArchiveChatSync_Validate_Invalid(t *testing.T) {
	cases := []struct {
		name     string
		payload  archivechat.ArchiveChatSyncPayload
		contains []string
	}{
		{"empty chatId", archivechat.ArchiveChatSyncPayload{}, []string{"chatId: required"}},
		{
			name:     "chatId too short",
			payload:  archivechat.ArchiveChatSyncPayload{ChatID: strings.Repeat("a", chatid.MinLen-1)},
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
