// Package lockchat holds domain types for chat:lock —
// locking one chat for the authenticated user via ChatStateService.LockChat.
//
// Pure Go — no infrastructure imports.
package lockchat

// LockChatPayload is the inbound DTO: only chatId. The session supplies
// userId for the LockChat RPC.
type LockChatPayload struct {
	ChatID string `json:"chatId"`
}

// LockChatAckPayload is RouteToUser'd to every live session of the locking
// user after LockChat succeeds. DeviceID is the device that locked.
type LockChatAckPayload struct {
	ChatID   string `json:"chatId"`
	DeviceID string `json:"deviceId"`
}
