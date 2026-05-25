package messaging

// Conversation-update Kafka payloads.
//
// IMPORTANT: JSON casing is snake_case across these variants — the
// producer's literal contract for the group-metadata actions. The
// Go field names are PascalCase as the language requires, but the
// tags are bit-for-bit what the upstream service emits. Do NOT
// normalise — that would silently zero-out fields at decode time
// and produce a runtime bug the compiler cannot catch.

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
// The conversation_id → groupId rename happens here at the handler
// boundary: producer ships "conversation_id" (snake_case,
// conversation-service vocab); client API sees "groupId" (camelCase,
// group-UI vocab). No `userId` field — the recipient is identified
// by the target room.

// GroupUpdateInfoEvent is the outbound payload for
// EventGroupUpdateInfo.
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
