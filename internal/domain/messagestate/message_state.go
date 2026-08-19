package messagestate

// ChatMessageState is the clean domain shape for one chat's persisted
// last-seen/last-delivered message ids.
//
// The gateway does not interpret the ids; it only forwards them to
// clients or uses them for ordering. Upstream semantics are owned by
// message-state-service.
type ChatMessageState struct {
	ChatID             string
	LastSeenMsgID      string
	LastDeliveredMsgID string
}
