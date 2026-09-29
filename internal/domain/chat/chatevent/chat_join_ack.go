// Package chatevent holds the wire-payload types for chat-related
// events. Sub-package of chat/ — depends only on chat itself; the
// prior presence dependency was removed when ChatJoinAckData's
// Presence field was retired.
package chatevent

import (
	"socket-gateway-service/internal/domain/chat"
)

// ChatJoinAckData is the wire payload carried by the CHAT_JOIN_ACK
// event. JSON tags use camelCase to match the cross-platform contract.
//
// REMOVED: the prior `presence` field (presence.ResolvedPresence —
// the Phase 17 unified-presence-shape carrier) is gone. Clients
// that need the chat partner's presence subscribe via the dedicated
// user:presence:update event / fetch via the presence API; embedding
// it in CHAT_JOIN_ACK was a request-time snapshot that became stale
// the moment the partner's status flipped. Do NOT re-introduce it
// here — keep presence in its dedicated channel where it can
// stream updates.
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
//
// CanViewLastSeen reports whether the requester is allowed to see the
// receiver's (UserID's) last-seen under the privacy policy. Fails
// closed: a policy lookup error yields false, never an error ACK.
type ChatJoinAckData struct {
	ChatID          string        `json:"chatId"`
	UserID          string        `json:"userId"`
	ChatType        chat.ChatType `json:"chatType"`
	Devices         []string      `json:"devices"`
	CanViewLastSeen bool          `json:"canViewLastSeen"`
}
