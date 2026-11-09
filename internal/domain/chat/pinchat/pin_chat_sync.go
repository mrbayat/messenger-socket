// Package pinchat holds domain types for PIN_CHAT_SYNC: set this
// user's chat-list pin flag, then notify their own devices.
// Not pinned messages — see directchat:pin:message for that.
//
// Pure Go — no infrastructure imports.
package pinchat

// PinChatSyncPayload is the inbound DTO ({chatId, pinned}).
// The authenticated session user owns the chat-state row.
type PinChatSyncPayload struct {
	ChatID string `json:"chatId"`
	Pinned bool   `json:"pinned"`
}

// PinChatSyncEvent is the RouteToUser fan-out payload. DeviceID is
// the device that changed the flag. No separate ACK — the
// originating device receives this fan-out too.
type PinChatSyncEvent struct {
	ChatID   string `json:"chatId"`
	Pinned   bool   `json:"pinned"`
	DeviceID string `json:"deviceId"`
}
