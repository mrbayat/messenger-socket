package pinchat

import (
	"socket-gateway-service/internal/domain/chat/chatid"
	"socket-gateway-service/internal/domain/validate"
)

// Validate checks chatId. Pinned may be true or false. Pure; error
// text is server-side only.
func (p PinChatSyncPayload) Validate() error {
	return validate.Field("chatId", chatid.Validate(p.ChatID))
}
