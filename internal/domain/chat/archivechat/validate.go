package archivechat

import (
	"socket-gateway-service/internal/domain/chat/chatid"
	"socket-gateway-service/internal/domain/validate"
)

// Validate checks chatId. Archived may be true or false. Pure; error
// text is server-side only.
func (p ArchiveChatSyncPayload) Validate() error {
	return validate.Field("chatId", chatid.Validate(p.ChatID))
}
