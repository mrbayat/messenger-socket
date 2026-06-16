package keys

import (
	"strings"

	"socket-gateway-service/internal/domain/chat/directmessage"
)

// ackHashPrefix maps an AckType to its Redis key prefix. Explicit
// mapping rather than %s/ToLower of the enum, so the on-the-wire enum
// value ("DELIVERED"/"SEEN") is decoupled from the key namespace and
// the single-message and batch paths of the SAME AckType always derive
// the identical key. Unknown types fall back to the lowercased enum so
// a future AckType is never silently aliased onto an existing one.
func ackHashPrefix(ackType directmessage.AckType) string {
	switch ackType {
	case directmessage.AckTypeDelivered:
		return "delivery"
	case directmessage.AckTypeSeen:
		return "seen"
	default:
		return strings.ToLower(string(ackType))
	}
}

// MessageAckHash builds the Redis HASH key holding per-message
// first-ack markers for one (ackType, chat, user) tuple. Format:
//
//	deliveryAck:{chatID:userID}   (AckTypeDelivered)
//	seenAck:{chatID:userID}       (AckTypeSeen)
//
// FIELDS of the hash are messageIDs; the value is "1" (never read by
// logic — branching is on HSETNX's new/duplicate result). Per-field
// TTL is applied with HEXPIRE so an active chat's hash never grows
// unbounded (Redis deletes the hash when its last field expires).
//
// The {chatID:userID} braces are a Redis Cluster HASH-TAG: the slot is
// computed only from the bytes inside the first {...}, pinning ALL of
// one (chat,user)'s ack fields to a single key on a single slot. A
// whole batch therefore touches exactly one key, so the batch Lua
// script is cluster-safe by construction (all KEYS share a slot). On a
// single-node deployment the hash-tag is inert but harmless.
//
// AckType namespacing is the key PREFIX (deliveryAck vs seenAck), so
// DELIVERED and SEEN markers for the same message coexist on the same
// slot without ever colliding — one never erases the other.
//
// Notable: deviceID is INTENTIONALLY NOT in the key. Idempotency is
// per-user-per-message, not per-device: once any one of user X's
// devices acks a message, every subsequent device ack is a duplicate
// (the local echo still fires; the sender-side confirm broadcast does
// not).
func MessageAckHash(ackType directmessage.AckType, chatID, userID string) string {
	var b strings.Builder
	prefix := ackHashPrefix(ackType)
	b.Grow(len(prefix) + len("Ack:{:}") + len(chatID) + len(userID))
	b.WriteString(prefix)
	b.WriteString("Ack:{")
	b.WriteString(chatID)
	b.WriteByte(':')
	b.WriteString(userID)
	b.WriteByte('}')
	return b.String()
}
