package unlockchat_test

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"socket-gateway-service/internal/domain/chat/chatid"
	"socket-gateway-service/internal/domain/chat/unlockchat"
)

func TestUnlockChatPayload_Validate(t *testing.T) {
	valid := unlockchat.UnlockChatPayload{ChatID: strings.Repeat("a", chatid.MinLen)}
	assert.NoError(t, valid.Validate())

	cases := []struct {
		name     string
		chatID   string
		contains string
	}{
		{"empty", "", "chatId: required"},
		{"too_short", strings.Repeat("a", chatid.MinLen-1), "chatId: below minimum length"},
		{"too_long", strings.Repeat("a", chatid.MaxLen+1), "chatId: exceeds maximum length"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := (unlockchat.UnlockChatPayload{ChatID: tc.chatID}).Validate()
			require.Error(t, err)
			assert.ErrorContains(t, err, tc.contains)
		})
	}
}
