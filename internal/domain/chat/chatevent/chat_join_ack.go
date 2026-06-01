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
	"socket-gateway-service/internal/domain/chat"
	"socket-gateway-service/internal/domain/presence"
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
//
// Devices is the list of the RECEIVER's (UserID's) registered device
// IDs, sourced from userdevicequery.UserDeviceQueryService at
// emit-time. ALL of the receiver's devices — no current-device
// exclusion (the receiver is a different user than the requester in
// the normal case; the requester's own devices aren't in the
// receiver's list). Empty array on Redis-cache miss + gRPC failure
// or zero-device receiver (NEVER an error path — chat-join still
// succeeds; the device list is informational).
//
// On the wire, always a JSON array (never null) — the use case
// normalises a nil slice to []string{} before emit so clients can
// rely on the array's presence.
type ChatJoinAckData struct {
	ChatID   string                    `json:"chatId"`
	UserID   string                    `json:"userId"`
	ChatType chat.ChatType             `json:"chatType"`
	Presence presence.ResolvedPresence `json:"presence"`
	Devices  []string                  `json:"devices"`
}
