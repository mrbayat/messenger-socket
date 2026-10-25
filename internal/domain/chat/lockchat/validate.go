package lockchat

import (
	"socket-gateway-service/internal/domain/chat/chatid"
	"socket-gateway-service/internal/domain/validate"
)

// Validate checks chatId. Pure; the error text is server-side only.
func (p LockChatPayload) Validate() error {
	return validate.Field("chatId", chatid.Validate(p.ChatID))
}
