// Package chatevent holds the wire-payload types for chat-related
// events. It is a sub-package of chat/ specifically to break the
// import cycle that would otherwise form once event payloads
// reference shared presence types:
//
//	domain/chat              ← (no infrastructure deps)
//	domain/presence          ← imports chat (for ChatType)
//	domain/chat/chatevent    ← imports chat AND presence (allowed; sub-pkg
//	                            depends on parent + presence; chat itself
//	                            does NOT import presence)
package chatevent

import (
	"github.com/matfa/api-gateway-websocket/internal/domain/chat"
	"github.com/matfa/api-gateway-websocket/internal/domain/presence"
)

// ChatJoinAckData is the wire payload carried by the CHAT_JOIN_ACK
// event. JSON tags use camelCase to match the cross-platform contract.
//
// Phase 17 unified the presence shape: this struct now carries
// presence.ResolvedPresence directly (was a private ChatJoinPresenceView
// in Phase 16). The wire shape changed:
//
//	Phase 16: presence: { isOnline: bool, lastSeenAt, onlineDevices }   (omitted on deny)
//	Phase 17: presence: { status: "ONLINE"|"OFFLINE"|null, lastSeenAt, onlineDevices }
//
// Always present, with a nullable status; clients now read one
// schema across CHAT_JOIN_ACK and user:presence:update.
type ChatJoinAckData struct {
	ChatID   string                    `json:"chatId"`
	UserID   string                    `json:"userId"`
	ChatType chat.ChatType             `json:"chatType"`
	Presence presence.ResolvedPresence `json:"presence"`
}
