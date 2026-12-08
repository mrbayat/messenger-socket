package notification

// Notification-type constants — the wire values clients/producers
// agree on. Each constant maps one-to-one to an entry in
// supportedTypes; adding a new type is one constant here + one
// entry in the map.
//
// FORMAT CONVENTION: colon-separated namespaced strings
// ("<domain>:<sub-domain>:<action>") so future product groupings
// stay readable as the list grows. The producer's contract pins
// the exact strings — do NOT rename without coordinating
// cross-team.
const (
	// TypeChatDirectNew is fired when a direct-message arrives
	// for a user. Payload contract (owned by the producer):
	//
	//	{ "chatId": "...", "messageId": "..." }
	//
	// The gateway's dispatcher / placeholder provider does not
	// inspect the payload today — it's forwarded to the provider
	// verbatim.
	TypeChatDirectNew = "chat:direct:new"

	// TypeChatGroupNew is fired when a group message arrives for a
	// member whose PRIMARY (mobile) device is offline. Payload
	// contract (owned by the producer):
	//
	//	{
	//	  "groupId": "...",
	//	  "messageId": "...",
	//	  "messageType": "...",
	//	  "senderUserId": "...",
	//	  "senderDeviceId": "..."
	//	}
	TypeChatGroupNew = "chat:group:new"

	// TypeCallIncoming is fired when a voice/video call is
	// started and the callee's PRIMARY (mobile) device is
	// OFFLINE. Payload contract (owned by the producer):
	//
	//	{
	//	  "senderUserId": "...",
	//	  "senderDeviceId": "...",
	//	  "callRoomId": "...",
	//	  "callType": "VOICE|VIDEO",
	//	  "chatType": "DIRECT|GROUP"
	//	}
	TypeCallIncoming = "call:incoming"

	// TypeCallEnded is fired when the caller cancels a still-
	// pending (ringing) call via CALL_LEAVED and the callee's
	// PRIMARY (mobile) device is OFFLINE. Payload contract
	// (owned by the producer):
	//
	//	{
	//	  "callerUserId": "...",
	//	  "callRoomId": "..."
	//	}
	TypeCallEnded = "call:ended"
)

// supportedTypes is the registry of notification types the gateway
// will dispatch. Today: a simple set. When per-type behaviour
// emerges (different providers, different priorities, different
// per-type payload schemas, per-type rate limits), evolve this to
// map[string]TypeConfig. Do NOT pre-design that — wait for the
// concrete need.
//
// Unexported by design — every access goes through IsSupported so
// callers don't read the underlying map shape. Frees us to change
// the value type later without churn at call sites.
var supportedTypes = map[string]struct{}{
	TypeChatDirectNew: {},
	TypeChatGroupNew:  {},
	TypeCallIncoming:  {},
	TypeCallEnded:     {},
}

// IsSupported reports whether notificationType is one the gateway
// will dispatch. Unknown types are skipped at the dispatcher with a
// WARN log — almost always a producer/consumer drift to investigate.
func IsSupported(notificationType string) bool {
	_, ok := supportedTypes[notificationType]
	return ok
}
