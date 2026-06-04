// Package room is the centralised builder for Socket.IO room names.
// Hardcoded room names anywhere outside this package are forbidden;
// every handler / use case / service references these helpers so the
// format and prefix change in exactly one place.
//
// Why package-level functions and not a Names struct? Consistency
// with every prior cache-key builder in the project (Phases 8-13);
// no state to inject; auto-completes well at the call site.
package room

import "strings"

// DirectChat returns the room name for a DIRECT-chat membership leg
// owned by userID. Format:
//
//	direct:chat:room:{chatID}:{userID}
//
// NOTE: this is one room PER (chat, user), not one room shared
// between the two participants. Joining/leaving is per-user and
// broadcasts are addressed per-user-per-chat. Do NOT change the
// format without coordinating with every upstream service that
// publishes into these rooms.
func DirectChat(chatID, userID string) string {
	var b strings.Builder
	b.Grow(len("direct:chat:room::") + len(chatID) + len(userID))
	b.WriteString("direct:chat:room:")
	b.WriteString(chatID)
	b.WriteByte(':')
	b.WriteString(userID)
	return b.String()
}

// UserPersonal returns the per-user room every one of that user's
// sockets joins on connect. Format:
//
//	user:room:{userID}
//
// This is the canonical broadcast target for user-scoped events that
// must reach every device of a user (typing indicators, presence
// pushes, multi-device sync). Joining is implicit at connection time
// (the socket adapter does it); call sites only need to BUILD the
// name here when they want to address the room.
//
// Do NOT change the format without coordinating with every cross-
// platform consumer that subscribes to user-scoped rooms.
func UserPersonal(userID string) string {
	var b strings.Builder
	b.Grow(len("user:room:") + len(userID))
	b.WriteString("user:room:")
	b.WriteString(userID)
	return b.String()
}

// GroupChat returns the shared room for a group chat — the single
// broadcast target that every member of the group subscribes to.
// Format:
//
//	group:chat:room:{groupID}
//
// Unlike DirectChat (one room per (chat, user) leg), there is ONE
// room per group regardless of member count. Group membership
// changes that need to inform "everyone still in the group" address
// this room; events targeted at a specific member's devices
// continue to use UserPersonal.
//
// Do NOT change the format without coordinating with every cross-
// platform consumer that publishes into or subscribes to group
// rooms.
func GroupChat(groupID string) string {
	var b strings.Builder
	b.Grow(len("group:chat:room:") + len(groupID))
	b.WriteString("group:chat:room:")
	b.WriteString(groupID)
	return b.String()
}

// UserDevice returns the per-device subscription room for ONE
// specific device of ONE specific user. Used by direct-message
// delivery so each device of a multi-device user receives ITS OWN
// end-to-end-encrypted ciphertext — without cross-device payload
// mixing the way a coarser-grained UserPersonal broadcast would.
//
// Format:
//
//	user:room:{userID}:device:{deviceID}
//
// Compare with UserPersonal (user:room:{userID}): UserPersonal
// fans to every device the user has; UserDevice targets one. Pick
// UserPersonal when every device should see the event (presence
// pushes, typing indicators, multi-device sync); pick UserDevice
// when the payload itself varies per device (E2E ciphertexts).
//
// Do NOT change the format without coordinating with every cross-
// platform consumer that subscribes to per-device rooms.
func UserDevice(userID, deviceID string) string {
	var b strings.Builder
	b.Grow(len("user:room::device:") + len(userID) + len(deviceID))
	b.WriteString("user:room:")
	b.WriteString(userID)
	b.WriteString(":device:")
	b.WriteString(deviceID)
	return b.String()
}

// Call returns the Socket.IO room every participant socket joins on
// CALL_JOIN. Format:
//
//	call:room:{callRoomID}
//
// This is the broadcast target for in-call SFU signaling events
// (future phases: producer-added, peer-left, etc.). Distinct keyspace
// from the Redis call:room:{id} state key — one is a Socket.IO adapter
// room, the other a cache key — so the shared string is not a
// collision.
func Call(callRoomID string) string {
	var b strings.Builder
	b.Grow(len("call:room:") + len(callRoomID))
	b.WriteString("call:room:")
	b.WriteString(callRoomID)
	return b.String()
}
