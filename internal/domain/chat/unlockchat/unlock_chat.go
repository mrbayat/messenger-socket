// Package unlockchat holds domain types for chat:unlock —
// unlocking one chat for the authenticated user via ChatStateService.UnlockChat.
//
// Pure Go — no infrastructure imports.
package unlockchat

// UnlockChatPayload is the inbound DTO: only chatId. The session supplies
// userId for the UnlockChat RPC.
type UnlockChatPayload struct {
	ChatID string `json:"chatId"`
}

// UnlockChatAckPayload is RouteToUser'd to every live session of the unlocking
// user after UnlockChat succeeds. DeviceID is the device that unlocked.
type UnlockChatAckPayload struct {
	ChatID   string `json:"chatId"`
	DeviceID string `json:"deviceId"`
}
