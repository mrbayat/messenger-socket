package messaging

// Group-chat-events Kafka payloads. Wire is camelCase.

// GroupMessagesDeletedData is the Data payload of a
// TopicGroupChatEvents envelope whose Action ==
// ActionGroupMessagesDeleted. Parsed in this phase for
// wire-contract validation only — realtime fan-out is deferred to
// a future phase (see the handler TODO).
type GroupMessagesDeletedData struct {
	Scope      string   `json:"scope"`
	MessageIDs []string `json:"messageIds"`
	UserIDs    []string `json:"userIds"`
	GroupID    string   `json:"groupId"`
}

// GroupClearedData is the Data payload for ActionGroupCleared.
// Single-user emit: UserID is gateway-internal routing target;
// GroupID + ConversationDeleted are the wire fields the recipient's
// client needs.
type GroupClearedData struct {
	UserID              string `json:"userId"`
	ConversationDeleted bool   `json:"conversationDeleted"`
	GroupID             string `json:"groupId"`
}

// MessageFullyReadData is the Data payload for
// ActionMessageFullyRead. SenderID is the gateway-internal routing
// target — the sender of the original message receives the
// fully-read receipt, not the readers. MessageID + GroupID are the
// wire fields (GroupID is renamed to chatId on outbound, see
// GroupMessageFullySeenEvent).
type MessageFullyReadData struct {
	MessageID string `json:"messageId"`
	SenderID  string `json:"senderId"`
	GroupID   string `json:"groupId"`
}

// Outbound socket-event payloads.

// GroupMessageClearEvent is the outbound payload for
// EventGroupMessageClear. Note: no userId — routing metadata.
type GroupMessageClearEvent struct {
	GroupID             string `json:"groupId"`
	ConversationDeleted bool   `json:"conversationDeleted"`
}

// GroupMessageFullySeenEvent is the outbound payload for
// EventGroupMessageFullySeen.
//
// Vocabulary rename: the producer says "groupId" (group-service
// nomenclature); the WebSocket client API says "chatId"
// (chat-client nomenclature). The gateway is the cheapest place
// to bridge — two characters at the assignment site, no
// abstraction. Same justified exception used by
// conversation_updated.
//
// Note: no senderId on the outbound — the recipient (the sender)
// already knows who they are; that field would be redundant on
// the wire.
type GroupMessageFullySeenEvent struct {
	MessageID string `json:"messageId"`
	ChatID    string `json:"chatId"`
}

// GroupMessageDeletedEvent is the outbound payload for
// EventGroupMessageDeleted. The same shape ships for both scope
// branches (ScopeForMe and ScopeForEveryone); the scope field
// itself discriminates on the client.
//
// Note: no userIds on the outbound — the recipient set has
// already been resolved (single user for for_me; every group
// member from UserGroupsService for for_everyone) and translated
// into broadcast target rooms by the time this struct is
// marshalled. Routing metadata does not belong on the wire.
type GroupMessageDeletedEvent struct {
	GroupID    string   `json:"groupId"`
	MessageIDs []string `json:"messageIds"`
	Scope      string   `json:"scope"`
}
