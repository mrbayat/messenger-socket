package messaging

// Conversation-update Kafka payloads.
//
// IMPORTANT: JSON casing is intentionally mixed across the four
// variants below — the two chat-flag actions (ArchiveChanged,
// PinChanged) ship as camelCase on the wire, while the two group
// metadata actions (GroupEdited, GroupProfilePictureUpdated) ship as
// snake_case. This reflects the producer's literal contract; the Go
// field names are PascalCase as the language requires, but the tags
// are bit-for-bit what the upstream service emits. Do NOT normalise
// to a uniform style — that would silently zero-out fields at decode
// time and produce a runtime bug the compiler cannot catch.

// ArchiveChangedData is the Data payload of a TopicConversationUpdated
// envelope whose Action == ActionArchiveChanged. Wire is camelCase.
type ArchiveChangedData struct {
	UserID         string `json:"userId"`
	IsArchive      bool   `json:"isArchive"`
	ConversationID string `json:"conversationId"`
}

// PinChangedData is the Data payload for ActionPinChanged. Wire is
// camelCase, identical-shape to ArchiveChangedData except for the
// flag name.
type PinChangedData struct {
	UserID         string `json:"userId"`
	IsPin          bool   `json:"isPin"`
	ConversationID string `json:"conversationId"`
}

// GroupEditedData is the Data payload for ActionGroupEdited. Wire is
// snake_case. Parsed in this phase for wire-contract validation; the
// outbound socket-event implementation is deferred (see the handler
// TODO).
type GroupEditedData struct {
	GroupName      string `json:"group_name"`
	Description    string `json:"description"`
	ConversationID string `json:"conversation_id"`
}

// GroupProfilePictureUpdatedData is the Data payload for
// ActionGroupProfilePictureUpdated. Wire is snake_case. Parsed for
// wire-contract validation; emit deferred.
type GroupProfilePictureUpdatedData struct {
	ConversationID string `json:"conversation_id"`
}

// Outbound socket-event payloads.
//
// These two types exist because the inbound field name
// `conversationId` becomes `chatId` on the WebSocket wire — Kafka
// uses conversation-service vocabulary, the client API uses
// chat-client vocabulary, and the gateway is the cheapest place to
// bridge the two. This is the justified exception to the consumer
// family's "no unnecessary mapping" rule: two small, bounded types
// for the rename only. No `userId` field — the recipient is
// identified by the target room.

// ArchiveChangedEvent is the outbound socket payload for
// EventConversationArchive.
type ArchiveChangedEvent struct {
	IsArchive bool   `json:"isArchive"`
	ChatID    string `json:"chatId"`
}

// PinChangedEvent is the outbound socket payload for
// EventConversationPin.
type PinChangedEvent struct {
	IsPin  bool   `json:"isPin"`
	ChatID string `json:"chatId"`
}

// GroupUpdateInfoEvent is the outbound payload for
// EventGroupUpdateInfo. Vocabulary rename mirrors the chat-flag
// events: producer sends "conversation_id" (snake_case,
// conversation-service vocab); client API sees "groupId"
// (camelCase, group-UI vocab). One assignment at the handler
// boundary — no abstraction.
type GroupUpdateInfoEvent struct {
	GroupName   string `json:"groupName"`
	Description string `json:"description"`
	GroupID     string `json:"groupId"`
}

// GroupUpdateProfilePictureEvent is the outbound payload for
// EventGroupUpdateProfilePicture. Same conversation_id → groupId
// rename. No avatar URL on the wire — clients refresh out-of-band
// on receipt of this event.
type GroupUpdateProfilePictureEvent struct {
	GroupID string `json:"groupId"`
}
