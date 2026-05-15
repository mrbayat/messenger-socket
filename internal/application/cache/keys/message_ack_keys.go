package keys

import (
	"strings"

	"github.com/matfa/api-gateway-websocket/internal/domain/chat/directmessage"
)

// MessageAckMarker builds the Redis key for a per-user first-delivery
// idempotency marker. Format:
//
//	message:ack:{lowercase-acktype}:{chatID}:{messageID}:{userID}
//
// The ackType segment is the SINGLE namespace separator between
// DELIVERED and SEEN markers — both can coexist for the same
// (chat, message, user) tuple without colliding. Lowercased for
// cosmetic consistency with the project's lowercase-prefix
// convention; the AckType constant values are uppercase on the wire
// but the key uses lowercase — a presentation choice that does NOT
// affect behavior.
//
// Notable: deviceID is INTENTIONALLY NOT in the key. Idempotency is
// per-user-per-message, not per-device. When user X has three
// devices and any one of them acks the message, ALL of user X's
// subsequent device acks are duplicates from the gateway's
// perspective — the local echo still fires (every device gets a
// round-trip confirmation), but the sender-side confirm broadcast
// and the outbox row only fire on the first.
func MessageAckMarker(ackType directmessage.AckType, chatID, messageID, userID string) string {
	var b strings.Builder
	at := strings.ToLower(string(ackType))
	b.Grow(len("message:ack:::::") + len(at) + len(chatID) + len(messageID) + len(userID))
	b.WriteString("message:ack:")
	b.WriteString(at)
	b.WriteByte(':')
	b.WriteString(chatID)
	b.WriteByte(':')
	b.WriteString(messageID)
	b.WriteByte(':')
	b.WriteString(userID)
	return b.String()
}
