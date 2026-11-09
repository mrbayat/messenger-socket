// Package archivechat holds domain types for ARCHIVE_CHAT_SYNC: set
// this user's chat-list archive flag, then notify their own devices.
//
// Pure Go — no infrastructure imports.
package archivechat

// ArchiveChatSyncPayload is the inbound DTO ({chatId, archived}).
// The authenticated session user owns the chat-state row.
type ArchiveChatSyncPayload struct {
	ChatID   string `json:"chatId"`
	Archived bool   `json:"archived"`
}

// ArchiveChatSyncEvent is the RouteToUser fan-out payload. DeviceID is
// the device that changed the flag. No separate ACK — the
// originating device receives this fan-out too.
type ArchiveChatSyncEvent struct {
	ChatID   string `json:"chatId"`
	Archived bool   `json:"archived"`
	DeviceID string `json:"deviceId"`
}
