package messaging

// Direct-chat-events Kafka payloads. Wire is camelCase for both
// variants (consistent with most of the consumer family).

// ChatDeletedData is the Data payload of a TopicDirectChatEvents
// envelope whose Action == ActionChatDeleted. UserID is the
// gateway-internal routing target (the user whose chat was
// cleared); ChatID + ConversationDeleted are the wire fields the
// recipient's client needs.
type ChatDeletedData struct {
	UserID              string `json:"userId"`
	ConversationDeleted bool   `json:"conversationDeleted"`
	ChatID              string `json:"chatId"`
}

// MessagesDeletedData is the Data payload for ActionMessagesDeleted.
// UserIDs is the gateway-internal recipient list — every user in
// the slice receives the outbound event in one batch broadcast.
// MessageIDs / ChatID / Scope are the wire fields each recipient's
// client uses to apply the deletion locally.
type MessagesDeletedData struct {
	ChatID     string   `json:"chatId"`
	Scope      string   `json:"scope"`
	MessageIDs []string `json:"messageIds"`
	UserIDs    []string `json:"userIds"`
}

// Outbound socket-event payloads.
//
// Routing metadata (UserID, UserIDs) is intentionally stripped: the
// recipient is identified by the target room, not by a payload
// field. Keeping these out of the wire reduces bytes and avoids
// leaking gateway-internal state to clients.

// DirectMessageClearChatEvent is the outbound payload for
// EventDirectMessageClearChat. Note: no userId.
type DirectMessageClearChatEvent struct {
	ChatID              string `json:"chatId"`
	ConversationDeleted bool   `json:"conversationDeleted"`
}

// DirectMessageDeletedEvent is the outbound payload for
// EventDirectMessageDeleted. Note: no userIds — the recipient list
// has already been resolved into the broadcast target rooms by the
// time this struct is marshalled.
type DirectMessageDeletedEvent struct {
	MessageIDs []string `json:"messageIds"`
	ChatID     string   `json:"chatId"`
	Scope      string   `json:"scope"`
}
