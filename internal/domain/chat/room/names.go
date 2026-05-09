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
